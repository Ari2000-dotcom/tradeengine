//! Today's orders in memory, grouped by account. The database is the record; this is what decisions are read from.
//! Only the database writer changes it, after a commit and in commit order, so it never runs ahead of the disk
//! and two changes to one order cannot be applied the wrong way round.
use crate::db::{today, OrderRow};
use std::{collections::{BTreeMap, HashMap, HashSet}, sync::RwLock};

#[derive(Default)]
struct Inner {
    day: String,
    rows: BTreeMap<i64, OrderRow>,
    /// Order ids of each account.
    of: HashMap<i64, Vec<i64>>,
    /// Accounts with a change nobody has acted on yet.
    changed: HashSet<i64>,
}

impl Inner {
    fn put(&mut self, row: OrderRow) {
        if !row.created.starts_with(&self.day) { return; }
        self.changed.insert(row.account_id);
        if !self.rows.contains_key(&row.id) { self.of.entry(row.account_id).or_default().push(row.id); }
        self.rows.insert(row.id, row);
    }
}

#[derive(Default)]
pub struct Book(RwLock<Inner>);

impl Book {
    pub fn load(&self, rows: Vec<OrderRow>) {
        let mut inner = self.0.write().unwrap_or_else(|e| e.into_inner());
        *inner = Inner { day: today(), ..Default::default() };
        for row in rows { inner.put(row); }
    }

    pub fn put(&self, rows: &[OrderRow]) {
        let mut inner = self.0.write().unwrap_or_else(|e| e.into_inner());
        for row in rows { inner.put(row.clone()); }
    }

    /// Reads under the lock; `work` must not write to the database.
    fn read<T>(&self, work: impl FnOnce(&Inner) -> T) -> T {
        let day = today();
        if self.0.read().unwrap_or_else(|e| e.into_inner()).day != day {
            // Past midnight: yesterday's orders are no longer today's.
            let mut inner = self.0.write().unwrap_or_else(|e| e.into_inner());
            if inner.day != day {
                inner.rows.retain(|_, o| o.created.starts_with(&day));
                let kept: HashSet<i64> = inner.rows.keys().copied().collect();
                inner.of.values_mut().for_each(|ids| ids.retain(|id| kept.contains(id)));
                inner.day = day;
            }
        }
        work(&self.0.read().unwrap_or_else(|e| e.into_inner()))
    }

    /// Looks at every order without copying any.
    pub fn scan<T>(&self, work: impl FnOnce(&mut dyn Iterator<Item = &OrderRow>) -> T) -> T {
        self.read(|inner| work(&mut inner.rows.values()))
    }

    /// All of them, newest first.
    pub fn all(&self) -> Vec<OrderRow> { self.read(|inner| inner.rows.values().rev().cloned().collect()) }

    /// Those of some accounts, newest first.
    pub fn of(&self, accounts: &HashSet<i64>) -> Vec<OrderRow> {
        self.read(|inner| {
            let mut ids: Vec<i64> = accounts.iter().filter_map(|a| inner.of.get(a)).flatten().copied().collect();
            ids.sort_unstable_by(|a, b| b.cmp(a));
            ids.iter().filter_map(|id| inner.rows.get(id)).cloned().collect()
        })
    }

    /// Whether any of an account's orders passes, looking at them in place.
    pub fn any_of(&self, account: i64, test: impl Fn(&OrderRow) -> bool) -> bool {
        self.read(|inner| inner.of.get(&account).is_some_and(|ids| ids.iter().filter_map(|id| inner.rows.get(id)).any(&test)))
    }

    pub fn by_ids(&self, ids: &[i64]) -> Vec<OrderRow> { self.read(|inner| ids.iter().filter_map(|id| inner.rows.get(id)).cloned().collect()) }

    /// The accounts changed since this was last asked.
    pub fn take_changed(&self) -> HashSet<i64> { std::mem::take(&mut self.0.write().unwrap_or_else(|e| e.into_inner()).changed) }
}
