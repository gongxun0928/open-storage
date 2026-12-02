//! Listing a bucket: a walk of its directory tree in key order, one page of
//! entries at a time, that picks up where an earlier page stopped.
//!
//! The MetaStore hands a directory out in pages, in name order, starting from
//! any name. That is what the walk relies on: it reads one page at a time,
//! whatever the size of the directory, and a later page of the listing starts
//! reading right where the earlier one stopped.
//!
//! Key order is not name order. Below one directory the keys of a directory
//! `a` start with `a/`, which sorts after `a-1` and before `a0`: a directory
//! has to wait for the entries that sort before its keys, and that is what
//! `Level::held` keeps track of.

use futures::future::join_all;
use open_client::{CacheFileSystem, DirEntry, InodeAttr, InodeKind};
use open_common::{Error, InodeId, Result};

/// Entries asked per page of a directory.
const PAGE: u32 = 1000;

/// What an earlier page of a listing reported already. The walk leaves it out.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Bound {
    /// Every key up to this one, whichever it is: what `start-after` names,
    /// and what a continuation token names after an object.
    After(String),
    /// Every key up to this prefix, and every key below it: what a
    /// continuation token names after a common prefix.
    Prefix(String),
}

impl Bound {
    /// The key the listing goes on from.
    pub(crate) fn key(&self) -> &str {
        match self {
            Self::After(key) | Self::Prefix(key) => key,
        }
    }

    /// Whether the object at `key` was reported already.
    fn has_object(&self, key: &str) -> bool {
        match self {
            Self::After(after) => key <= after.as_str(),
            Self::Prefix(prefix) => key <= prefix.as_str() || key.starts_with(prefix),
        }
    }

    /// Whether every key below the directory `dir` was reported already.
    /// `dir` is that directory's first key, its name ending in a slash.
    fn has_directory(&self, dir: &str) -> bool {
        match self {
            // Only when the listing went on from a key past the whole directory.
            Self::After(after) => dir < after.as_str() && !after.starts_with(dir),
            Self::Prefix(prefix) => {
                let within = prefix.starts_with(dir) && prefix != dir;
                !within && (dir.starts_with(prefix) || dir < prefix.as_str())
            }
        }
    }

    /// The bound of the walk inside the directory `dir`: `None` once nothing
    /// below it was reported.
    fn inside(&self, dir: &str) -> Option<Self> {
        match self {
            // The listing went on from a key in there.
            Self::After(after) => after.starts_with(dir).then(|| self.clone()),
            // It ended on a prefix in there.
            Self::Prefix(prefix) => {
                (prefix.starts_with(dir) && prefix != dir).then(|| self.clone())
            }
        }
    }
}

/// One page of a listing.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct Page {
    /// The objects of the page, with their attributes, in key order.
    pub objects: Vec<(String, InodeAttr)>,
    /// The common prefixes of the page, in key order.
    pub prefixes: Vec<String>,
    /// Where the listing goes on once the page is full; `None` when it listed the last items.
    pub next: Option<Bound>,
}

/// One thing a listing reports: an object, or the prefix a group of keys rolled up into.
enum Item {
    Object { key: String, inode_id: InodeId },
    Prefix(String),
}

/// The items of a page while it fills up.
#[derive(Default)]
struct Items {
    objects: Vec<(String, InodeId)>,
    prefixes: Vec<String>,
    /// The last item listed: where the listing goes on when the page is full.
    last: Option<Bound>,
    next: Option<Bound>,
}

impl Items {
    /// Lists `item`. Returns `false` once the page is full, `item` being the
    /// first one left out.
    fn push(&mut self, item: Item, max_keys: usize) -> bool {
        if let Item::Prefix(prefix) = &item
            && self.prefixes.last() == Some(prefix)
        {
            // Keys rolled up into one prefix list it once.
            return true;
        }
        if self.objects.len() + self.prefixes.len() == max_keys {
            self.next = self.last.take();
            return false;
        }
        self.last = Some(match &item {
            Item::Object { key, .. } => Bound::After(key.clone()),
            Item::Prefix(prefix) => Bound::Prefix(prefix.clone()),
        });
        match item {
            Item::Object { key, inode_id } => self.objects.push((key, inode_id)),
            Item::Prefix(prefix) => self.prefixes.push(prefix),
        }
        true
    }
}

/// The listing of the keys below `prefix` of one bucket.
pub(crate) struct Listing<'a> {
    pub prefix: &'a str,
    /// What rolls keys up into one common prefix; nothing when empty.
    pub delimiter: &'a str,
    /// The most items one page holds.
    pub max_keys: usize,
}

impl Listing<'_> {
    /// One page of the listing: the first, or the one after `bound`.
    pub async fn page(
        &self,
        fs: &CacheFileSystem,
        bucket: InodeAttr,
        bound: Option<Bound>,
    ) -> Result<Page> {
        let mut items = Items::default();
        if self.max_keys != 0
            && let Some(start) = self.start(fs, bucket, bound).await?
        {
            let mut stack = vec![start];
            while self.step(fs, &mut stack, &mut items).await? {}
        }
        self.describe(fs, items).await
    }

    /// Where the walk starts: the directory the prefix names, or the one its
    /// last name is below. `None` when there is no such directory, so no key below the prefix.
    async fn start(
        &self,
        fs: &CacheFileSystem,
        bucket: InodeAttr,
        bound: Option<Bound>,
    ) -> Result<Option<Level>> {
        // No key has an empty name in it: a prefix with one names nothing.
        if self.prefix.starts_with('/') || self.prefix.contains("//") {
            return Ok(None);
        }
        let (above, last) = self.prefix.rsplit_once('/').unwrap_or(("", self.prefix));
        let mut dir = bucket;
        let mut dir_key = String::new();
        for name in above.split('/').filter(|name| !name.is_empty()) {
            let Some(found) = directory(fs, dir.inode_id, name).await? else {
                return Ok(None);
            };
            dir = found;
            dir_key.push_str(name);
            dir_key.push('/');
        }
        self.level(fs, dir.inode_id, dir_key, last.to_owned(), bound)
            .await
            .map(Some)
    }

    /// One step of the walk: it lists an item, skips what an earlier page
    /// reported, or goes into or out of a directory. Returns whether the
    /// walk goes on.
    async fn step(
        &self,
        fs: &CacheFileSystem,
        stack: &mut Vec<Level>,
        items: &mut Items,
    ) -> Result<bool> {
        let top = stack.len() - 1;
        // What goes next at the top of the stack: the entry set aside, the
        // next one off the directory, or, that being done, a directory it held back.
        let entry = match stack[top].front.take() {
            Some(entry) => entry,
            None => match stack[top].next(fs).await? {
                Some(entry) => entry,
                None => {
                    return match stack[top].held.first() {
                        Some(_) => {
                            let held = stack[top].held.remove(0);
                            self.release(fs, stack, items, held).await
                        }
                        None => {
                            // The last directory to empty ends the walk.
                            if stack.len() == 1 {
                                Ok(false)
                            } else {
                                stack.pop();
                                Ok(true)
                            }
                        }
                    };
                }
            },
        };

        let dir = entry.kind == InodeKind::Directory;
        let key = format!("{}{}", stack[top].dir_key, entry.name);
        // A directory held back goes first when its keys sort before this
        // entry. Those are in key order, so it is the first of them.
        let goes_first = stack[top]
            .held
            .first()
            .is_some_and(|held| sorts_before(&held.key, &key, dir));
        if goes_first {
            stack[top].front = Some(entry);
            let held = stack[top].held.remove(0);
            return self.release(fs, stack, items, held).await;
        }

        // Reported by an earlier page: left out.
        if let Some(bound) = &stack[top].bound {
            let reported = if dir {
                bound.has_directory(&format!("{key}/"))
            } else {
                bound.has_object(&key)
            };
            if reported {
                return Ok(true);
            }
        }

        // What the delimiter rolls up is one common prefix.
        let rolled_up = (!self.delimiter.is_empty())
            .then(|| self.rolled_up(&key, dir))
            .flatten();
        if !dir {
            if let Some(prefix) = rolled_up {
                return Ok(items.push(Item::Prefix(prefix), self.max_keys));
            }
            return Ok(items.push(
                Item::Object {
                    key,
                    inode_id: entry.inode_id,
                },
                self.max_keys,
            ));
        }

        // A directory waits: entries may still come that sort before its
        // keys. It is one common prefix when the delimiter rolls it up and
        // an earlier page reported nothing below it; the walk goes below
        // otherwise, for what is left there.
        let first = format!("{key}/");
        let bound = stack[top]
            .bound
            .as_ref()
            .and_then(|bound| bound.inside(&first));
        let held = Held {
            key: first,
            inode_id: entry.inode_id,
            prefix: rolled_up.filter(|_| bound.is_none()),
            bound,
        };
        let at = stack[top]
            .held
            .partition_point(|before| before.key < held.key);
        stack[top].held.insert(at, held);
        Ok(true)
    }

    /// The walk of the directory `dir_id`, whose keys start with `dir_key`.
    /// `under` is what the names to list start with, at the directory the
    /// prefix ends in; empty below it.
    async fn level(
        &self,
        fs: &CacheFileSystem,
        dir_id: InodeId,
        dir_key: String,
        under: String,
        bound: Option<Bound>,
    ) -> Result<Level> {
        // The pages start right where the prefix begins or, further on,
        // right where an earlier page stopped in this directory: whatever is
        // before that an earlier page reported, or the prefix leaves out.
        let mut after = just_before(&under);
        let mut held = Vec::new();
        if let Some(stopped) = bound
            .as_ref()
            .and_then(|bound| bound.key().strip_prefix(dir_key.as_str()))
        {
            let name = stopped.split('/').next().unwrap_or("");
            let seek = just_before(name);
            if seek > after {
                after = seek;
                held = read_past(self, fs, dir_id, &dir_key, name, &under, bound.as_ref()).await?;
            }
        }
        Ok(Level {
            dir_key,
            entries: Entries {
                dir_id,
                after,
                buffer: Vec::new().into_iter(),
                done: false,
            },
            under,
            bound,
            front: None,
            held,
        })
    }

    /// The common prefix the delimiter rolls the entry at `key` up into;
    /// `None` when it rolls nothing up. Under the delimiter `/` a directory
    /// rolls up by its own slash.
    fn rolled_up(&self, key: &str, dir: bool) -> Option<String> {
        if self.delimiter.is_empty() {
            return None;
        }
        Some(match key[self.prefix.len()..].find(self.delimiter) {
            Some(i) => key[..self.prefix.len() + i + self.delimiter.len()].to_owned(),
            None if dir && self.delimiter == "/" => format!("{key}/"),
            None => return None,
        })
    }

    /// Lets a directory that was held back go: into the page as one prefix,
    /// or into the walk, which then goes below it.
    async fn release(
        &self,
        fs: &CacheFileSystem,
        stack: &mut Vec<Level>,
        items: &mut Items,
        held: Held,
    ) -> Result<bool> {
        if let Some(prefix) = held.prefix {
            return Ok(items.push(Item::Prefix(prefix), self.max_keys));
        }
        stack.push(
            self.level(fs, held.inode_id, held.key, String::new(), held.bound)
                .await?,
        );
        Ok(true)
    }

    /// The page as the S3 API reports it: every object with what the
    /// MetaStore knows about it.
    async fn describe(&self, fs: &CacheFileSystem, items: Items) -> Result<Page> {
        // One call per object, all at once.
        let attrs = join_all(
            items
                .objects
                .iter()
                .map(|(_, inode_id)| fs.getattr(*inode_id)),
        )
        .await;
        let mut objects = Vec::with_capacity(items.objects.len());
        for ((key, _), attr) in items.objects.into_iter().zip(attrs) {
            match attr {
                Ok(attr) => objects.push((key, attr)),
                // Gone meanwhile, its mount removed say: what is not there is not listed.
                Err(Error::NotFound(_)) => {}
                Err(error) => return Err(error),
            }
        }
        Ok(Page {
            objects,
            prefixes: items.prefixes,
            next: items.next,
        })
    }
}

/// Whether the keys below a directory held back sort before the entry at
/// `key`: that entry's own key, or, for a directory `dir`, its keys.
///
/// `held` is the held directory's first key, its name ending in a slash.
fn sorts_before(held: &str, key: &str, dir: bool) -> bool {
    let (held, key) = (held.as_bytes(), key.as_bytes());
    let shared = held.iter().zip(key).take_while(|(h, k)| h == k).count();
    match (held.get(shared), key.get(shared)) {
        (Some(held), Some(key)) => held < key,
        // `key` ran out, so the entry's name is the start of the held
        // directory's: the held keys go first only if the next byte of their
        // name sorts before the slash that ends a directory's name.
        (Some(next), None) => dir && *next < b'/',
        // `held` ran out, at its slash: whatever `key` goes on with sorts after it.
        (None, Some(_)) => true,
        (None, None) => false,
    }
}

/// The directories a listing that stopped at `name` would read past, and
/// must not: those held back from the start.
///
/// The pages of that listing start right before `name`. Every name before
/// it holds keys an earlier page reported, but for one kind: a name that
/// `name` starts with, cut right before a character below the slash. The
/// keys of a directory of that name start with that name and a slash, and
/// the slash sorts after the character: they come after `name`. `a` is
/// such a name for `a.b`, and `part` for `part-005`.
async fn read_past(
    listing: &Listing<'_>,
    fs: &CacheFileSystem,
    dir_id: InodeId,
    dir_key: &str,
    name: &str,
    under: &str,
    bound: Option<&Bound>,
) -> Result<Vec<Held>> {
    let mut held = Vec::new();
    for cut in (1..name.len()).filter(|&cut| name.as_bytes()[cut] < b'/') {
        let cover = &name[..cut];
        // Only names the prefix covers are listed, wherever they sort.
        if !cover.starts_with(under) {
            continue;
        }
        if let Some(attr) = directory(fs, dir_id, cover).await? {
            let key = format!("{dir_key}{cover}");
            let first = format!("{key}/");
            let bound = bound.and_then(|bound| bound.inside(&first));
            held.push(Held {
                key: first,
                inode_id: attr.inode_id,
                prefix: listing.rolled_up(&key, true).filter(|_| bound.is_none()),
                bound,
            });
        }
    }
    Ok(held)
}

/// `name` without its last character.
#[cfg(test)]
fn before(name: &str) -> String {
    let mut chars = name.chars();
    chars.next_back();
    chars.as_str().to_owned()
}

/// The name right before `name`, as a page is concerned: the page that starts
/// after it has `name` first. For a name ending in ASCII that is the name
/// with its last byte down by one, which nothing sorts between; any other
/// name loses its last character.
fn just_before(name: &str) -> String {
    let mut chars = name.chars();
    match chars.next_back() {
        Some(last @ '\x01'..='\x7F') => {
            format!("{}{}", chars.as_str(), char::from(last as u8 - 1))
        }
        _ => chars.as_str().to_owned(),
    }
}

/// The directory `name` below the directory `parent_id`, if there is one.
async fn directory(
    fs: &CacheFileSystem,
    parent_id: InodeId,
    name: &str,
) -> Result<Option<InodeAttr>> {
    match fs.lookup(parent_id, name).await {
        Ok(attr) if attr.kind == InodeKind::Directory => Ok(Some(attr)),
        Ok(_) | Err(Error::NotFound(_)) => Ok(None),
        Err(error) => Err(error),
    }
}

/// One directory the walk is in.
struct Level {
    /// Every key below this directory starts with `dir_key`.
    dir_key: String,
    /// The entries of the directory, in name order, a page at a time.
    entries: Entries,
    /// At the directory the prefix ends in: what the names to list start
    /// with. Before them the prefix is not reached, past them it is over.
    /// Empty below that directory, where everything is listed.
    under: String,
    /// What an earlier page reported below this directory.
    bound: Option<Bound>,
    /// The entry taken off `entries` that waits for the directories held back.
    front: Option<DirEntry>,
    /// Directories waiting for entries that sort before their keys, in key order.
    held: Vec<Held>,
}

/// A directory held back at a level of the walk.
struct Held {
    /// Its first key, the directory's name ending in a slash: where its keys sort.
    key: String,
    inode_id: InodeId,
    /// What an earlier page reported below it.
    bound: Option<Bound>,
    /// The common prefix the delimiter rolls it up into, which lists it
    /// whole. `None` for a directory to walk below.
    prefix: Option<String>,
}

/// The entries of a directory, in name order, a page at a time.
struct Entries {
    dir_id: InodeId,
    /// The name the next page starts after.
    after: String,
    buffer: std::vec::IntoIter<DirEntry>,
    /// Whether the last page was read.
    done: bool,
}

impl Level {
    /// The next entry of the directory, `None` once the listed part of it is done.
    async fn next(&mut self, fs: &CacheFileSystem) -> Result<Option<DirEntry>> {
        loop {
            if let Some(entry) = self.entries.buffer.next() {
                // Entries come in name order: the first past what the prefix
                // covers ends the directory.
                if !entry.name.starts_with(&self.under) {
                    if entry.name < self.under {
                        continue;
                    }
                    self.entries.done = true;
                    return Ok(None);
                }
                return Ok(Some(entry));
            }
            if self.entries.done {
                return Ok(None);
            }
            let page = fs
                .read_dir_page(self.entries.dir_id, &self.entries.after, PAGE)
                .await?;
            self.entries.after = page.next_page_token;
            self.entries.done = self.entries.after.is_empty();
            self.entries.buffer = page.entries.into_iter();
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use open_client::mock::{Cluster, MockWorker};
    use open_common::ROOT_INODE_ID;

    use super::*;

    /// A directory was reported by an earlier page exactly once every key
    /// below it was.
    #[test]
    fn a_directory_is_reported_once_every_key_below_it_is() {
        const NAMES: [&str; 6] = ["", "a", "a-b", "a.b", "ab", "b"];
        let dirs: Vec<String> = NAMES
            .iter()
            .flat_map(|a| NAMES.iter().map(move |b| (a, b)))
            .flat_map(|(a, b)| NAMES.iter().map(move |c| (a, b, c)))
            .map(|(a, b, c)| format!("{a}/{b}/{c}/"))
            .collect();
        let mut bounds: Vec<Bound> = dirs.iter().map(|dir| Bound::Prefix(dir.clone())).collect();
        bounds.extend(dirs.iter().map(|dir| Bound::After(dir.clone())));
        bounds.extend(
            dirs.iter()
                .flat_map(|dir| NAMES.iter().map(move |name| format!("{dir}{name}")))
                .map(Bound::After),
        );

        for bound in &bounds {
            for dir in &dirs {
                // Every key below `dir` that is asked about: what a name
                // makes of the directory, and one right past where the bound
                // is, for a bound that is inside the directory.
                let past = format!("{}{}", before(bound.key()), char::MAX);
                let keys = NAMES
                    .iter()
                    .map(|name| format!("{dir}{name}"))
                    .chain([past])
                    .filter(|key| key.starts_with(dir))
                    .collect::<Vec<_>>();
                let reported = keys.iter().all(|key| bound.has_object(key));
                assert_eq!(
                    bound.has_directory(dir),
                    reported,
                    "{bound:?} against {dir}"
                );
                // A directory that is not reported as a whole still holds
                // the place the listing stopped at, unless nothing below it
                // was reported.
                if !reported {
                    let untouched = keys.iter().all(|key| !bound.has_object(key));
                    assert!(
                        untouched || bound.inside(dir).is_some(),
                        "{bound:?} inside {dir}"
                    );
                }
            }
        }
    }

    /// The name a page starts after comes right before the one it must have
    /// first.
    #[test]
    fn a_page_starts_right_before_the_name_it_must_have_first() {
        assert_eq!(just_before("part-005"), "part-004");
        assert_eq!(just_before("b"), "a");
        assert_eq!(just_before("a1"), "a0");
        // ASCII down to the NUL byte undercuts a name; anything else cannot
        // be, and loses its last character.
        assert_eq!(just_before("a\u{1}"), "a\0");
        assert_eq!(just_before("ab\u{20ac}"), "ab");
        assert_eq!(just_before(""), "");
    }

    /// A small deterministic source of numbers.
    struct Rng(u64);

    impl Rng {
        /// The next number, below `n`.
        fn below(&mut self, n: usize) -> usize {
            self.0 = self
                .0
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            (self.0 >> 33) as usize % n
        }
    }

    /// The names keys are made of. They sort close to one another, which is
    /// where key order and name order part ways.
    const NAMES: [&str; 8] = ["a", "ab", "a-b", "a.b", "b", "ba", "b-a", "c"];

    /// The page the S3 API promises, worked out from every key of the bucket
    /// the obvious way: all of them in order, the reported ones left out, the
    /// rest rolled up and counted.
    fn model(
        keys: &[String],
        prefix: &str,
        delimiter: &str,
        bound: Option<&Bound>,
        max_keys: usize,
    ) -> (Vec<String>, Vec<String>, Option<Bound>) {
        let mut items = Vec::new();
        for key in keys.iter().filter(|key| {
            key.starts_with(prefix) && !bound.is_some_and(|bound| bound.has_object(key))
        }) {
            let rolled_up = (!delimiter.is_empty())
                .then(|| key[prefix.len()..].find(delimiter))
                .flatten();
            let item = match rolled_up {
                Some(i) => Item::Prefix(key[..prefix.len() + i + delimiter.len()].to_owned()),
                None => Item::Object {
                    key: key.clone(),
                    inode_id: 0,
                },
            };
            // A prefix is one item, however many keys rolled up into it.
            let repeated = matches!(
                (items.last(), &item),
                (Some(Item::Prefix(seen)), Item::Prefix(prefix)) if seen == prefix
            );
            if !repeated {
                items.push(item);
            }
        }
        let truncated = items.len() > max_keys;
        items.truncate(max_keys);
        let next = truncated.then(|| match items.last() {
            Some(Item::Object { key, .. }) => Bound::After(key.clone()),
            Some(Item::Prefix(prefix)) => Bound::Prefix(prefix.clone()),
            None => unreachable!("a truncated page lists an item"),
        });
        let split = |prefixes: bool| {
            items
                .iter()
                .filter_map(|item| match item {
                    Item::Object { key, .. } if !prefixes => Some(key.clone()),
                    Item::Prefix(prefix) if prefixes => Some(prefix.clone()),
                    _ => None,
                })
                .collect()
        };
        (split(false), split(true), next)
    }

    /// A cluster whose `ds` mount holds a tree of 50 keys made of `NAMES`,
    /// and those keys, in order.
    async fn forest(seed: u64) -> (Cluster, Vec<String>) {
        let cluster = Cluster::start(1, vec![MockWorker::new()], 16).await;
        let store = &cluster.meta[0];
        let ds = store.dir(ROOT_INODE_ID, "ds");
        let mut rng = Rng(seed | 1);
        let mut keys: Vec<String> = Vec::new();
        let mut dirs: HashMap<(InodeId, String), InodeId> = HashMap::new();
        while keys.len() < 50 {
            let depth = 1 + rng.below(3);
            let names: Vec<&str> = (0..depth).map(|_| NAMES[rng.below(NAMES.len())]).collect();
            let key = names.join("/");
            // A file has nothing below it, and a key is one key: of a key
            // that is there already, and the keys below it, this one goes.
            if keys.iter().any(|other| {
                other == &key
                    || other.starts_with(&format!("{key}/"))
                    || key.starts_with(&format!("{other}/"))
            }) {
                continue;
            }
            let mut parent = ds;
            for name in &names[..depth - 1] {
                parent = *dirs
                    .entry((parent, (*name).to_owned()))
                    .or_insert_with(|| store.dir(parent, name));
            }
            store.file(parent, names[depth - 1], 7, "", 4, 4);
            keys.push(key);
            keys.sort();
        }
        (cluster, keys)
    }

    #[tokio::test]
    async fn every_page_says_what_the_keys_in_order_say() {
        for seed in [0x5EED, 0xC0F_FEED, 0x1234_5678] {
            let (cluster, keys) = forest(seed).await;
            let fs = cluster.connect().await;
            let bucket = fs.lookup(ROOT_INODE_ID, "ds").await.unwrap();

            // Where a listing may have stopped: nowhere, at keys of the tree
            // and just inside them, or past everything.
            let mut bounds = vec![
                None,
                Some(Bound::After("a".into())),
                Some(Bound::After("zz".into())),
            ];
            for key in keys.iter().step_by(7) {
                bounds.push(Some(Bound::After(key.clone())));
                bounds.push(Some(Bound::Prefix(format!("{key}/"))));
            }

            for prefix in ["", "a/", "a", "a-b/", "b/", "c"] {
                for delimiter in ["", "/", "-", "a"] {
                    for max_keys in [1, 4, 1000] {
                        for bound in &bounds {
                            let listing = Listing {
                                prefix,
                                delimiter,
                                max_keys,
                            };
                            let mut bound = bound.clone();
                            let mut pages = 0;
                            loop {
                                let page = listing
                                    .page(&fs, bucket.clone(), bound.clone())
                                    .await
                                    .unwrap();
                                let (objects, prefixes, next) =
                                    model(&keys, prefix, delimiter, bound.as_ref(), max_keys);
                                let listed: Vec<String> =
                                    page.objects.iter().map(|(key, _)| key.clone()).collect();
                                assert_eq!(
                                    (listed, page.prefixes.clone(), page.next.clone()),
                                    (objects, prefixes, next),
                                    "tree {seed:x}, {prefix:?}, {delimiter:?}, max-keys {max_keys}, after {bound:?}"
                                );
                                match page.next {
                                    Some(next) => {
                                        bound = Some(next);
                                        pages += 1;
                                        assert!(pages <= keys.len(), "the listing does not end");
                                    }
                                    None => break,
                                }
                            }
                        }
                    }
                }
            }
        }
    }
}
