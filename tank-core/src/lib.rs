mod as_value;
mod column;
mod connection;
mod dataset;
mod decode_type;
mod driver;
mod entity;
mod executor;
mod expression;
mod interval;
mod join;
mod pool;
mod pool_config;
mod query;
mod relations;
mod row;
mod table_ref;
mod transaction;
mod util;
mod value;
mod writer;

pub use __export::*;
pub use ::futures::{self, Stream};

#[doc(hidden)]
pub mod __export {
    pub use crate::{
        Error, Result, as_value::*, column::*, connection::*, dataset::*, decode_type::*,
        driver::*, entity::*, executor::*, expression::*, impl_executor_transaction, interval::*,
        join::*, month_to_number, number_to_month, pool::*, pool_config::*, possibly_parenthesized,
        query::*, relations::*, row::*, table_ref::*, take_until, transaction::*, util::*,
        value::*, writer::*,
    };
}

pub type Result<T> = anyhow::Result<T>;
pub type Error = anyhow::Error;
