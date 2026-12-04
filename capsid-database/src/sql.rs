use rusqlite::{Connection, Transaction, TransactionBehavior};

pub trait Transactions {
    fn write(&mut self) -> rusqlite::Result<Transaction<'_>>;

    fn snapshot(&self) -> rusqlite::Result<Transaction<'_>>;
}

impl Transactions for Connection {
    fn write(&mut self) -> rusqlite::Result<Transaction<'_>> {
        self.transaction_with_behavior(TransactionBehavior::Immediate)
    }

    fn snapshot(&self) -> rusqlite::Result<Transaction<'_>> {
        self.unchecked_transaction()
    }
}
