use std::any::{Any, TypeId};
use std::collections::HashMap;

/// A read-model table of the in-memory store: a marker type naming the table and fixing its row.
pub trait Table: 'static {
    /// One row; rows are keyed by `String` id.
    type Row: Clone + PartialEq + Send + Sync + 'static;
}

/// Typed read-model tables, one per [`Table`] marker type.
#[derive(Default)]
pub struct Tables {
    tables: HashMap<TypeId, Box<dyn ErasedTable>>,
}

impl Tables {
    /// The table's rows by key; created empty on first access.
    pub fn table<T: Table>(&mut self) -> &mut HashMap<String, T::Row> {
        let erased = self
            .tables
            .entry(TypeId::of::<T>())
            .or_insert_with(|| Box::new(Rows::<T>(HashMap::new())));
        &mut downcast_mut::<T>(erased.as_mut()).0
    }

    /// The table's rows by key; `None` when the table was never accessed through
    /// [`Tables::table`].
    #[must_use]
    pub fn get<T: Table>(&self) -> Option<&HashMap<String, T::Row>> {
        self.tables
            .get(&TypeId::of::<T>())
            .map(|erased| &downcast::<T>(erased.as_ref()).0)
    }
}

impl Clone for Tables {
    fn clone(&self) -> Self {
        Self {
            tables: self
                .tables
                .iter()
                .map(|(id, table)| (*id, table.clone_box()))
                .collect(),
        }
    }
}

struct Rows<T: Table>(HashMap<String, T::Row>);

trait ErasedTable: Any + Send + Sync {
    fn clone_box(&self) -> Box<dyn ErasedTable>;
    fn commit(&self, baseline: &Tables, root: &mut Tables);
    fn as_any(&self) -> &dyn Any;
    fn as_any_mut(&mut self) -> &mut dyn Any;
}

impl<T: Table> ErasedTable for Rows<T> {
    fn clone_box(&self) -> Box<dyn ErasedTable> {
        Box::new(Self(self.0.clone()))
    }

    fn commit(&self, baseline: &Tables, root: &mut Tables) {
        let before = baseline.get::<T>();
        for (key, value) in &self.0 {
            if before.and_then(|b| b.get(key)) == Some(value) {
                continue;
            }
            root.table::<T>().insert(key.clone(), value.clone());
        }
        let Some(before) = before else { return };
        let Some(target) = root
            .tables
            .get_mut(&TypeId::of::<T>())
            .map(|erased| &mut downcast_mut::<T>(erased.as_mut()).0)
        else {
            return;
        };
        for key in before.keys() {
            if !self.0.contains_key(key) {
                target.remove(key);
            }
        }
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn as_any_mut(&mut self) -> &mut dyn Any {
        self
    }
}

// The map is keyed by `TypeId::of::<T>()` and only ever holds a `Rows<T>` under it.
fn downcast<T: Table>(erased: &dyn ErasedTable) -> &Rows<T> {
    match erased.as_any().downcast_ref() {
        Some(rows) => rows,
        None => unreachable!("table keyed by another type"),
    }
}

fn downcast_mut<T: Table>(erased: &mut dyn ErasedTable) -> &mut Rows<T> {
    match erased.as_any_mut().downcast_mut() {
        Some(rows) => rows,
        None => unreachable!("table keyed by another type"),
    }
}

/// Applies to `root` only the rows `working` changed relative to `baseline`. Writing the whole
/// working copy back would erase rows another transaction committed after this one began.
///
/// Only `working`'s tables are visited: tables are created, never removed, and a rollback
/// restores a snapshot of `working` or `baseline` itself, so `working` holds every table
/// `baseline` does.
pub(crate) fn commit_tables(root: &mut Tables, baseline: &Tables, working: &Tables) {
    for table in working.tables.values() {
        table.commit(baseline, root);
    }
}
