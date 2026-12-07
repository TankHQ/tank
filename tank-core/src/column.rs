use crate::{
    AnyQuery, AsValue, DefaultValueType, Expression, ExpressionVisitor, OpPrecedence, SqlWriter,
    TableRef, ValueOwned, cow_str, writer::Context,
};
use proc_macro2::TokenStream;
use quote::{ToTokens, TokenStreamExt, quote};
use std::{
    borrow::Cow,
    collections::BTreeMap,
    hash::{Hash, Hasher},
};

/// Trait exposing column definition and reference.
pub trait ColumnTrait {
    /// Returns the column definition, including metadata like type and constraints.
    fn column_def(&self) -> &ColumnDef;
    /// Returns the reference identifying the column (name, table, schema).
    fn column_ref(&self) -> &ColumnRef;
}

/// Reference to a column.
#[derive(Default, Debug, Clone, PartialEq, Eq, Hash)]
pub struct ColumnRef {
    /// Name of the column.
    pub name: Cow<'static, str>,
    /// Name of the table.
    pub table: Cow<'static, str>,
    /// Name of the schema.
    pub schema: Cow<'static, str>,
}

impl ColumnRef {
    /// Create a column reference from just a name.
    pub fn new(name: impl Into<Cow<'static, str>>) -> Self {
        Self {
            name: name.into(),
            ..Default::default()
        }
    }
    /// Get the table reference for this column.
    pub fn table(&self) -> TableRef {
        TableRef {
            name: self.table.clone(),
            schema: self.schema.clone(),
            ..Default::default()
        }
    }
}

/// Primary key participation.
#[derive(Default, Clone, Copy, PartialEq, Eq, Debug)]
pub enum PrimaryKeyType {
    /// Full primary key.
    PrimaryKey,
    /// Part of a composite key.
    PartOfPrimaryKey,
    /// Not in primary key.
    #[default]
    None,
}

impl ToTokens for PrimaryKeyType {
    fn to_tokens(&self, tokens: &mut TokenStream) {
        tokens.append_all(match self {
            PrimaryKeyType::PrimaryKey => quote!(::tank::PrimaryKeyType::PrimaryKey),
            PrimaryKeyType::PartOfPrimaryKey => quote!(::tank::PrimaryKeyType::PartOfPrimaryKey),
            PrimaryKeyType::None => quote!(::tank::PrimaryKeyType::None),
        });
    }
}

/// Referential action for foreign key updates or deletes.
#[derive(Default, Debug, Clone, PartialEq, Eq)]
pub enum Action {
    /// No action.
    #[default]
    NoAction,
    /// Reject operation.
    Restrict,
    /// Propagate change.
    Cascade,
    /// Set to NULL.
    SetNull,
    /// Set to DEFAULT.
    SetDefault,
}

impl ToTokens for Action {
    fn to_tokens(&self, tokens: &mut TokenStream) {
        tokens.append_all(match self {
            Action::NoAction => quote! { ::tank::Action::NoAction },
            Action::Restrict => quote! { ::tank::Action::Restrict },
            Action::Cascade => quote! { ::tank::Action::Cascade },
            Action::SetNull => quote! { ::tank::Action::SetNull },
            Action::SetDefault => quote! { ::tank::Action::SetDefault },
        });
    }
}

/// Column specification.
#[derive(Default, Debug, Clone)]
pub struct ColumnDef {
    /// Column identity.
    pub column_ref: ColumnRef,
    /// Explicit SQL types.
    pub type_override: BTreeMap<&'static str, &'static str>,
    /// Type descriptor.
    pub value: ValueOwned,
    /// Is nullable.
    pub nullable: bool,
    /// Default expression.
    pub default: DefaultValueType,
    /// Primary key role.
    pub primary_key: PrimaryKeyType,
    /// Clustering key (relevant for ScyllaDB/Cassandra).
    pub clustering_key: bool,
    /// Single-column unique constraint.
    pub unique: bool,
    /// Foreign key target.
    pub references: Option<ColumnRef>,
    /// On delete action.
    pub on_delete: Option<Action>,
    /// On update action.
    pub on_update: Option<Action>,
    /// Comment.
    pub comment: &'static str,
}

impl ColumnDef {
    /// Column known only by its name.
    pub fn new(name: impl Into<Cow<'static, str>>) -> Self {
        Self {
            column_ref: ColumnRef::new(name),
            ..Default::default()
        }
    }
    /// Column with the empty value of a Rust type, e.g. `ColumnDef::from_type::<i32>("id")`.
    pub fn from_type<T: AsValue>(name: impl Into<Cow<'static, str>>) -> Self {
        Self {
            value: T::as_empty_value(),
            ..Self::new(name)
        }
    }
    /// Sets whether the column accepts `NULL`.
    pub const fn nullable(mut self, nullable: bool) -> Self {
        self.nullable = nullable;
        self
    }
    /// Marks the column as primary key, several marked columns form a composite key in the table builder.
    pub const fn primary_key(mut self) -> Self {
        self.primary_key = PrimaryKeyType::PrimaryKey;
        self
    }
    /// Marks the column as unique.
    pub const fn unique(mut self) -> Self {
        self.unique = true;
        self
    }
    /// Sets the column default value or expression.
    pub fn default_value(mut self, default: impl Into<DefaultValueType>) -> Self {
        self.default = default.into();
        self
    }
    /// Sets the foreign key target.
    pub fn references(mut self, references: ColumnRef) -> Self {
        self.references = Some(references);
        self
    }
    /// Sets the action performed when the referenced row is deleted.
    pub const fn on_delete(mut self, action: Action) -> Self {
        self.on_delete = Some(action);
        self
    }
    /// Sets the action performed when the referenced row is updated.
    pub const fn on_update(mut self, action: Action) -> Self {
        self.on_update = Some(action);
        self
    }
    /// Column name.
    pub const fn name(&self) -> &str {
        cow_str(&self.column_ref.name)
    }
    /// Table name.
    pub const fn table(&self) -> &str {
        cow_str(&self.column_ref.table)
    }
    /// Schema name.
    pub const fn schema(&self) -> &str {
        cow_str(&self.column_ref.schema)
    }
}

impl Expression for ColumnRef {
    fn write_query(&self, writer: &dyn SqlWriter, context: &mut Context, out: &mut AnyQuery) {
        writer.write_column_ref(context, out, self);
    }

    fn accept_visitor(
        &self,
        matcher: &mut dyn ExpressionVisitor,
        writer: &dyn SqlWriter,
        context: &mut Context,
        out: &mut AnyQuery,
    ) -> bool {
        matcher.visit_column(writer, context, out, self)
    }
}

impl OpPrecedence for ColumnRef {
    fn precedence(&self, _writer: &dyn SqlWriter) -> i32 {
        1_000_000
    }
}

/// The column name.
impl AsRef<str> for ColumnRef {
    fn as_ref(&self) -> &str {
        &self.name
    }
}

impl Expression for ColumnDef {
    fn write_query(&self, writer: &dyn SqlWriter, context: &mut Context, out: &mut AnyQuery) {
        writer.write_column_ref(context, out, &self.column_ref);
    }

    fn accept_visitor(
        &self,
        matcher: &mut dyn ExpressionVisitor,
        writer: &dyn SqlWriter,
        context: &mut Context,
        out: &mut AnyQuery,
    ) -> bool {
        matcher.visit_column(writer, context, out, &self.column_ref)
    }
}

impl OpPrecedence for ColumnDef {
    fn precedence(&self, _writer: &dyn SqlWriter) -> i32 {
        1_000_000
    }
}

impl PartialEq for ColumnDef {
    fn eq(&self, other: &Self) -> bool {
        self.column_ref == other.column_ref
    }
}

impl Eq for ColumnDef {}

impl Hash for ColumnDef {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.column_ref.hash(state)
    }
}

/// The column name.
impl AsRef<str> for ColumnDef {
    fn as_ref(&self) -> &str {
        self.name()
    }
}

impl<'a> From<&'a ColumnDef> for &'a ColumnRef {
    fn from(value: &'a ColumnDef) -> Self {
        &value.column_ref
    }
}
