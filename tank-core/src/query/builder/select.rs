use crate::{
    AnyQuery, BoxQueryBuilder, Dataset, Driver, EitherIterator, Expression, ExpressionCollection,
    NA, Query, SqlWriter,
};
use std::{iter, marker::PhantomData};

/// `SELECT [DISTINCT] columns [FROM dataset] [WHERE condition] [GROUP BY columns] [HAVING condition] [ORDER BY columns] [LIMIT n] [OFFSET n]`
///
/// Start with `Sql().select(columns)`.
pub trait SelectQuery<From>
where
    From: Dataset,
{
    /// Get SELECT expressions.
    fn get_select(&self) -> impl Iterator<Item = impl Expression> + Clone;

    /// Get FROM clause dataset.
    fn get_from<'s>(&'s self) -> &'s Option<From>;

    /// Get WHERE clause expression.
    fn get_where<'s>(&'s self) -> &'s Option<impl Expression>;

    /// Get GROUP BY expressions.
    fn get_group_by(&self) -> impl Iterator<Item = impl Expression> + Clone;

    /// Get HAVING clause expression.
    fn get_having(&self) -> &Option<impl Expression>;

    /// Get ORDER BY expressions.
    fn get_order_by(&self) -> impl Iterator<Item = impl Expression> + Clone;

    /// Get LIMIT value.
    fn get_limit(&self) -> Option<u32>;

    /// Get OFFSET value.
    fn get_offset(&self) -> Option<u32>;

    /// Whether the query selects distinct rows.
    fn is_distinct(&self) -> bool;
}

impl<'t, From, T> SelectQuery<From> for &'t T
where
    From: Dataset + 't,
    T: SelectQuery<From>,
{
    fn get_select(&self) -> impl Iterator<Item = impl Expression> + Clone {
        (**self).get_select()
    }

    fn get_from(&self) -> &Option<From> {
        (**self).get_from()
    }

    fn get_where(&self) -> &Option<impl Expression> {
        (**self).get_where()
    }

    fn get_group_by(&self) -> impl Iterator<Item = impl Expression> + Clone {
        (**self).get_group_by()
    }

    fn get_having(&self) -> &Option<impl Expression> {
        (**self).get_having()
    }

    fn get_order_by(&self) -> impl Iterator<Item = impl Expression> + Clone {
        (**self).get_order_by()
    }

    fn get_limit(&self) -> Option<u32> {
        (**self).get_limit()
    }

    fn get_offset(&self) -> Option<u32> {
        (**self).get_offset()
    }

    fn is_distinct(&self) -> bool {
        (**self).is_distinct()
    }
}

/// Typed builder for `SELECT` queries, enforcing SQL clause order at compile time:
/// `select` -> `distinct` -> `from` -> `where_expr` -> `group_by` -> `having` -> `order_by` -> `limit` -> `offset`.
///
/// Start with [`Sql::select`](crate::Sql::select).
pub struct SelectQueryBuilder<
    Select,
    Distinct = NA,
    From = NA,
    Where = NA,
    GroupBy = NA,
    Having = NA,
    OrderBy = NA,
    Limit = NA,
    Offset = NA,
    Insert = NA,
> {
    pub(crate) select: Select,
    pub(crate) from: Option<From>,
    pub(crate) where_expr: Option<Where>,
    pub(crate) group_by: Option<GroupBy>,
    pub(crate) having: Option<Having>,
    pub(crate) order_by: Option<OrderBy>,
    pub(crate) limit: Option<u32>,
    pub(crate) offset: Option<u32>,
    pub(crate) distinct: bool,
    pub(crate) _state: PhantomData<(Distinct, Limit, Offset)>,
    pub(crate) insert: Insert,
}

impl<S, D, From, W, G, H, O, L, Off, I> SelectQueryBuilder<S, D, From, W, G, H, O, L, Off, I>
where
    S: ExpressionCollection,
    From: Dataset,
    W: Expression,
    G: ExpressionCollection,
    H: Expression,
    O: ExpressionCollection,
{
    /// Returns the SELECT projection expressions.
    pub fn get_select(&self) -> impl Iterator<Item = impl Expression> + Clone {
        self.select.expr_iter()
    }

    /// Returns the FROM dataset, if set.
    pub const fn get_from(&self) -> &Option<From> {
        &self.from
    }

    /// Returns the WHERE condition expression, if set.
    pub const fn get_where(&self) -> &Option<impl Expression> {
        &self.where_expr
    }

    /// Returns the GROUP BY expressions.
    pub fn get_group_by(&self) -> impl Iterator<Item = impl Expression> + Clone {
        match &self.group_by {
            Some(v) => EitherIterator::Left(v.expr_iter()),
            None => EitherIterator::Right(iter::empty()),
        }
    }

    /// Returns the HAVING condition expression, if set.
    pub const fn get_having(&self) -> &Option<impl Expression> {
        &self.having
    }

    /// Returns the ORDER BY expressions.
    pub fn get_order_by(&self) -> impl Iterator<Item = impl Expression> + Clone {
        match &self.order_by {
            Some(v) => EitherIterator::Left(v.expr_iter()),
            None => EitherIterator::Right(iter::empty()),
        }
    }

    /// Returns the LIMIT row cap, if set.
    pub const fn get_limit(&self) -> Option<u32> {
        self.limit
    }

    /// Returns the OFFSET row skip count, if set.
    pub const fn get_offset(&self) -> Option<u32> {
        self.offset
    }

    /// Returns whether `SELECT DISTINCT` is enabled.
    pub const fn is_distinct(&self) -> bool {
        self.distinct
    }
}

impl<S, D, From, W, G, H, O, L, Off> SelectQueryBuilder<S, D, From, W, G, H, O, L, Off>
where
    S: ExpressionCollection,
    From: Dataset,
    W: Expression,
    G: ExpressionCollection,
    H: Expression,
    O: ExpressionCollection,
{
    /// Builds the query for `driver`.
    pub fn build<Drv: Driver>(&self, driver: &Drv) -> Query<Drv> {
        let mut query = AnyQuery::default();
        self.write_into(&driver.sql_writer(), &mut query);
        query.into()
    }

    /// Writes the statement into an existing query.
    pub fn write_into(&self, writer: &impl SqlWriter, out: &mut AnyQuery) {
        writer.write_select(out, self);
    }

    /// Erases the builder into a [`BoxQueryBuilder`], to store it and run it later on any executor.
    pub fn boxed(self) -> BoxQueryBuilder
    where
        Self: 'static,
    {
        BoxQueryBuilder::new(move |writer, out| self.write_into(writer, out))
    }
}

impl<S, D, F, W, G, H, O, L, I> SelectQueryBuilder<S, D, F, W, G, H, O, L, NA, I> {
    /// Skips the first `offset` rows (`OFFSET n`). Works with or without `.limit(..)`.
    ///
    /// Eg: `.offset(Some(20))`.
    pub fn offset(self, offset: Option<u32>) -> SelectQueryBuilder<S, D, F, W, G, H, O, L, u32, I> {
        SelectQueryBuilder {
            select: self.select,
            from: self.from,
            where_expr: self.where_expr,
            group_by: self.group_by,
            having: self.having,
            order_by: self.order_by,
            limit: self.limit,
            offset,
            distinct: self.distinct,
            _state: PhantomData,
            insert: self.insert,
        }
    }
}

impl<S, D, F, W, G, H, O, I> SelectQueryBuilder<S, D, F, W, G, H, O, NA, NA, I> {
    /// Caps the maximum number of returned rows (`LIMIT n`).
    ///
    /// Eg: `.limit(Some(50))`.
    pub fn limit(self, limit: Option<u32>) -> SelectQueryBuilder<S, D, F, W, G, H, O, u32, NA, I> {
        SelectQueryBuilder {
            select: self.select,
            from: self.from,
            where_expr: self.where_expr,
            group_by: self.group_by,
            having: self.having,
            order_by: self.order_by,
            limit,
            offset: self.offset,
            distinct: self.distinct,
            _state: PhantomData,
            insert: self.insert,
        }
    }
}

impl<S, D, F, W, G, H, I> SelectQueryBuilder<S, D, F, W, G, H, NA, NA, NA, I> {
    /// Sets the `ORDER BY` expressions.
    ///
    /// Eg: `.order_by(cols!(User::age DESC, User::name ASC))`.
    pub fn order_by<OrderBy>(
        self,
        order_by: OrderBy,
    ) -> SelectQueryBuilder<S, D, F, W, G, H, OrderBy, NA, NA, I>
    where
        OrderBy: ExpressionCollection,
    {
        SelectQueryBuilder {
            select: self.select,
            from: self.from,
            where_expr: self.where_expr,
            group_by: self.group_by,
            having: self.having,
            order_by: Some(order_by),
            limit: None,
            offset: self.offset,
            distinct: self.distinct,
            _state: PhantomData,
            insert: self.insert,
        }
    }
}

impl<S, D, F, W, G, I> SelectQueryBuilder<S, D, F, W, G, NA, NA, NA, NA, I> {
    /// Sets the `HAVING` condition applied after grouping.
    ///
    /// Eg: `.having(expr!(COUNT(*) >= 2))`.
    pub fn having<Having: Expression>(
        self,
        having: Having,
    ) -> SelectQueryBuilder<S, D, F, W, G, Having, NA, NA, NA, I> {
        SelectQueryBuilder {
            select: self.select,
            from: self.from,
            where_expr: self.where_expr,
            group_by: self.group_by,
            having: Some(having),
            order_by: Default::default(),
            limit: Default::default(),
            offset: self.offset,
            distinct: self.distinct,
            _state: PhantomData,
            insert: self.insert,
        }
    }
}

impl<S, D, F, W, I> SelectQueryBuilder<S, D, F, W, NA, NA, NA, NA, NA, I> {
    /// Sets the `GROUP BY` expressions.
    ///
    /// Eg: `.group_by(User::city)` or `.group_by([User::country, User::city])`.
    pub fn group_by<GroupBy>(
        self,
        group_by: GroupBy,
    ) -> SelectQueryBuilder<S, D, F, W, GroupBy, NA, NA, NA, NA, I>
    where
        GroupBy: ExpressionCollection,
    {
        SelectQueryBuilder {
            select: self.select,
            from: self.from,
            where_expr: self.where_expr,
            group_by: Some(group_by),
            having: Default::default(),
            order_by: Default::default(),
            limit: Default::default(),
            offset: self.offset,
            distinct: self.distinct,
            _state: PhantomData,
            insert: self.insert,
        }
    }
}

impl<S, D, F, I> SelectQueryBuilder<S, D, F, NA, NA, NA, NA, NA, NA, I> {
    /// Sets the `WHERE` filter condition. Passing `true` omits the `WHERE` clause.
    ///
    /// Eg: `.where_expr(expr!(User::active == true && User::age >= 18))`.
    pub fn where_expr<Where>(
        self,
        condition: Where,
    ) -> SelectQueryBuilder<S, D, F, Where, NA, NA, NA, NA, NA, I>
    where
        Where: Expression,
    {
        SelectQueryBuilder {
            select: self.select,
            from: self.from,
            where_expr: Some(condition),
            group_by: Default::default(),
            having: Default::default(),
            order_by: Default::default(),
            limit: Default::default(),
            offset: self.offset,
            distinct: self.distinct,
            _state: PhantomData,
            insert: self.insert,
        }
    }
}

impl<S, D, I> SelectQueryBuilder<S, D, NA, NA, NA, NA, NA, NA, NA, I> {
    /// Sets the `FROM` dataset (table, `(schema, table)` pair, entity `TableRef`, or `join!(..)`).
    ///
    /// Eg: `.from(User::table())`, `.from(("ops", "logs"))`, `.from(join!(Book JOIN Author ON Book::author == Author::id))`.
    pub fn from<From: Dataset>(
        self,
        from: From,
    ) -> SelectQueryBuilder<S, D, From, NA, NA, NA, NA, NA, NA, I> {
        SelectQueryBuilder {
            select: self.select,
            from: Some(from),
            where_expr: Default::default(),
            group_by: Default::default(),
            having: Default::default(),
            order_by: Default::default(),
            limit: Default::default(),
            offset: self.offset,
            distinct: self.distinct,
            _state: PhantomData,
            insert: self.insert,
        }
    }
}

impl<S, I> SelectQueryBuilder<S, NA, NA, NA, NA, NA, NA, NA, NA, I> {
    /// Selects distinct rows (`SELECT DISTINCT`). Must be called right after `.select(..)`.
    pub fn distinct(self) -> SelectQueryBuilder<S, bool, NA, NA, NA, NA, NA, NA, NA, I> {
        SelectQueryBuilder {
            select: self.select,
            from: None,
            where_expr: None,
            group_by: None,
            having: None,
            order_by: None,
            limit: None,
            offset: None,
            distinct: true,
            _state: PhantomData,
            insert: self.insert,
        }
    }
}

impl<S, D, From, W, G, H, O, L, Off, I> SelectQuery<From>
    for SelectQueryBuilder<S, D, From, W, G, H, O, L, Off, I>
where
    S: ExpressionCollection,
    From: Dataset,
    W: Expression,
    G: ExpressionCollection,
    H: Expression,
    O: ExpressionCollection,
{
    fn get_select(&self) -> impl Iterator<Item = impl Expression> + Clone {
        self.get_select()
    }

    fn get_from(&self) -> &Option<From> {
        self.get_from()
    }

    fn get_where(&self) -> &Option<impl Expression> {
        self.get_where()
    }

    fn get_group_by(&self) -> impl Iterator<Item = impl Expression> + Clone {
        self.get_group_by()
    }

    fn get_having(&self) -> &Option<impl Expression> {
        self.get_having()
    }

    fn get_order_by(&self) -> impl Iterator<Item = impl Expression> + Clone {
        self.get_order_by()
    }

    fn get_limit(&self) -> Option<u32> {
        self.get_limit()
    }

    fn get_offset(&self) -> Option<u32> {
        self.get_offset()
    }

    fn is_distinct(&self) -> bool {
        self.is_distinct()
    }
}
