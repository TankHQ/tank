mod column_trait;
mod decode_column;
mod decode_expression;
mod decode_join;
mod decode_table;
mod encode_column_def;
mod encode_column_ref;
mod field_value_trait;
mod frag_evaluated;
mod from_row_trait;

use crate::{
    column_trait::column_trait,
    decode_column::ColumnMetadata,
    decode_expression::{ExprList, decode_expression},
    decode_join::JoinParsed,
    decode_table::{TableMetadata, decode_table},
    encode_column_def::encode_column_def,
    field_value_trait::field_value_trait,
    frag_evaluated::flag_evaluated,
    from_row_trait::from_row_trait,
};
use proc_macro::TokenStream;
use proc_macro2::TokenStream as TokenStream2;
use quote::quote;
use syn::{
    Error, Ident, Index, ItemStruct, parse_macro_input, parse2, punctuated::Punctuated,
    token::AndAnd,
};

#[proc_macro_derive(Entity, attributes(tank))]
pub fn derive_entity(input: TokenStream) -> TokenStream {
    let table = match decode_table(parse_macro_input!(input as ItemStruct)) {
        Ok(table) => table,
        Err(error) => return error.into_compile_error().into(),
    };
    let ident = &table.item.ident;
    let name = &table.name;
    let schema = &table.schema;
    let (from_row_factory, from_row) = from_row_trait(&table);
    let (field_value_factory, field_value) = field_value_trait(&table);
    let primary_key_cols = table.primary_key.iter().map(|i| &table.columns[*i]);
    let primary_key = primary_key_cols.clone().map(|col| {
        let ident = &col.ident;
        quote!(self.#ident)
    });
    let primary_key_indices = &table.primary_key;
    // Borrowed slices of column indices, `'static` inside the `const` blocks they are placed in.
    let unique_indices = table
        .unique
        .iter()
        .filter(|v| !v.is_empty())
        .map(|v| quote!(::std::borrow::Cow::Borrowed(&[#(#v),*])));
    let primary_key_types = primary_key_cols.clone().map(|col| col.ty.clone());
    let (column_trait, column) = column_trait(&table);
    let field_values = table
        .columns
        .iter()
        .map(
            |ColumnMetadata {
                 ident,
                 ty,
                 conversion_type,
                 ..
             }| match conversion_type {
                Some(conversion_type) => quote!(::tank::AsValue::as_value(
                    ::std::convert::Into::<#conversion_type>::into(self.#ident.clone())
                )),
                None => quote!(#field_value_factory::<#ty>::value(&self.#ident)),
            },
        )
        .collect::<Vec<_>>();
    let owned_field_values = table
        .columns
        .iter()
        .map(
            |ColumnMetadata {
                 ident,
                 conversion_type,
                 ..
             }| match conversion_type {
                Some(conversion_type) => quote!(::tank::AsValue::as_value(
                    ::std::convert::Into::<#conversion_type>::into(self.#ident)
                )),
                None => quote!(::tank::AsValue::as_value(self.#ident)),
            },
        )
        .collect::<Vec<_>>();
    let columns_len = table.columns.len();
    let write_fields = field_values.iter().enumerate().map(|(i, value)| {
        let sep = (i > 0).then(|| quote!(out.push_str(", ");));
        quote!(#sep writer.write_value(context, out, &#value);)
    });
    let columns = table.columns.iter().map(|c| {
        let field = &c.ident;
        encode_column_def(&c, quote!(<#ident as #column_trait>::#field))
    });
    let primary_key_condition = table.primary_key.iter().enumerate().map(|(i, pki)| {
        let ident = table.columns[*pki].ident.clone();
        let span = ident.span();
        (ident, Ident::new(&format!("pk{}", i), span))
    });
    let primary_key_condition_declaration = primary_key_condition
        .clone()
        .enumerate()
        .map(|(i, (_, pk))| {
            let i = Index::from(i);
            quote! { let #pk = primary_key.#i.to_owned(); }
        })
        .collect::<TokenStream2>();
    let primary_key_condition_expression = primary_key_condition
        .clone()
        .map(|(field, pk)| quote!(#ident::#field == # #pk))
        .collect::<Punctuated<_, AndAnd>>();
    quote! {
        #from_row
        #field_value
        #column

        impl ::tank::AsEntity for #ident {
            type Entity = #ident;
            fn as_entity(&self) -> &#ident {
                self
            }
            #[inline]
            fn into_values<'a>(self) -> impl ExactSizeIterator<Item = ::tank::Value<'a>>
            where
                Self: 'a,
            {
                let values: [::tank::Value<'a>; #columns_len] = [#(#owned_field_values),*];
                values.into_iter()
            }
        }

        impl ::tank::Entity for #ident {
            type PrimaryKey<'a> = (#(&'a #primary_key_types,)*);

            fn table() -> &'static ::tank::TableRef {
                static COLUMNS: ::std::sync::LazyLock<Box<[::tank::ColumnDef]>> =
                    ::std::sync::LazyLock::new(|| Box::new([#(#columns),*]));
                static RESULT: ::std::sync::LazyLock<::tank::TableRef> =
                    ::std::sync::LazyLock::new(|| {
                        let mut table =
                            ::tank::TableRef::new(::std::borrow::Cow::Borrowed(#name));
                        table.schema = ::std::borrow::Cow::Borrowed(#schema);
                        table.columns = ::std::borrow::Cow::Borrowed(&**COLUMNS);
                        table
                            .with_primary_key(::std::borrow::Cow::Borrowed(
                                const { &[#(#primary_key_indices),*] },
                            ))
                            .with_unique(::std::borrow::Cow::Borrowed(
                                const { &[#(#unique_indices),*] },
                            ))
                    });
                &RESULT
            }

            fn primary_key<'a>(&'a self) -> Self::PrimaryKey<'a> {
                (#(&#primary_key,)*)
            }

            fn primary_key_expr(&self) -> impl ::tank::Expression {
                let primary_key = self.primary_key();
                #primary_key_condition_declaration
                ::tank::expr!(#primary_key_condition_expression)
            }

            #[inline]
            fn row_values(&self) -> impl ExactSizeIterator<Item = ::tank::Value<'_>> {
                let values: [::tank::Value<'_>; #columns_len] = [#(#field_values),*];
                values.into_iter()
            }

            #[inline(always)]
            fn from_row(
                row: impl ::tank::Row,
            ) -> ::tank::Result<Self> {
                #from_row_factory::<Self>::from_row(row)
            }
        }

        impl ::tank::OpPrecedence for #ident {
            fn precedence(&self, _: &dyn ::tank::SqlWriter) -> i32 {
                0
            }
        }

        impl ::tank::Expression for #ident {
            fn write_query(
                &self,
                writer: &dyn ::tank::SqlWriter,
                context: &mut ::tank::Context,
                out: &mut ::tank::AnyQuery,
            ) {
                #(#write_fields)*
            }
        }
    }
    .into()
}

#[proc_macro]
/// Build a typed join tree from a concise SQL-like syntax.
///
/// The grammar supports standard join variants (`JOIN`, `INNER JOIN`, `LEFT
/// JOIN`, `LEFT OUTER JOIN`, `RIGHT JOIN`, `RIGHT OUTER JOIN`, `FULL OUTER
/// JOIN`, `OUTER JOIN`, `CROSS JOIN`, `NATURAL JOIN`) plus nesting via parentheses
/// and chaining multiple joins in sequence. Optional `ON <expr>` clauses are
/// parsed into expressions using the same rules as [`expr!`].
///
/// Tables may be aliased by following them with an identifier (`MyTable MT
/// JOIN Other ON MT.id == Other.other_id`). Parentheses group joins when
/// building larger trees.
///
/// *Example*:
/// ```ignore
/// let books = join!(Book JOIN Author ON Book::author == Author::id)
///     .select(
///         executor,
///         expr!(Book::title, Author::name as author, Book::year),
///         true,
///         None,
///     )
///     .and_then(|row| async { Books::from_row(row) })
///     .try_collect::<HashSet<_>>()
///     .await?;
/// ```
pub fn join(input: TokenStream) -> TokenStream {
    let result = parse_macro_input!(input as JoinParsed);
    result.0.into()
}

#[proc_macro]
/// Parse one or more comma-separated Rust expressions into typed SQL expression trees.
///
/// The macro accepts a subset of Rust syntax with additional sentinel tokens for SQL semantics:
/// - `42`, `1.2`, `"Alpha"`, `true`, `NULL`, `[1, 2, 3]` literal values
/// - `#value` variable evaluation
/// - `RadioLog::signal_strength` column reference
/// - `Operator::id == #some_uuid` comparison: `==`, `!=`, `>`, `>=`, `<`, `<=`
/// - `!Operator::is_certified || RadioLog::signal_strength < -20` logical: `&&`, `||`, `!`
/// - `(a + b) * (c - d)` math operations: `+`, `-`, `*`, `/`, `%`
/// - `(flags >> 1) & 3` bitwise operations: `|`, `&`, `<<`, `>>`
/// - `[1, 2, 3][0]` array or map indexing
/// - `User::metadata -> "address" ->> "city"` JSON access (`->` JSON value, `->>` scalar text, 0-based array indices)
/// - `User::profile.age` struct field access
/// - `alpha == ? && beta > ?` prepared statement parameters
/// - `col == NULL`, `col != NULL` null check, it becomes `IS NULL`/`IS NOT NULL`
/// - `COUNT(*)`, `SUM(RadioLog::signal_strength)` function calls and aggregates
/// - `CURRENT_TIMESTAMP_MS()` milliseconds since Unix epoch (translated per driver)
/// - `|x, y| 2 * x + y` lambda expressions for higher-order functions (`FILTER`, `TRANSFORM`)
/// - `1 as alias` aliasing, `CAST(1 as u128)` type casting
/// - `User::age = 30`, `User::score += 5` assignments for `UPDATE ... SET`
/// - `User::age DESC`, `User::name ASC` ordering for `ORDER BY`
/// - `PI` identifiers
/// - `value != "ab%" as LIKE` pattern matching, it becomes `value NOT LIKE 'ab%'`,
///   it also supports `REGEXP` and `GLOB` (actual support depends on the driver)
/// - `-(-PI) + 2 * (5 % (2 + 1)) == 7 && !(4 < 2)` combination of the previous
///
/// Return type by arity:
/// - Empty (`expr!()`): yields [`tank::NA`], which is an empty collection in `select`/`group_by`/`order_by`/`set` and `false` in `WHERE`/`HAVING`.
/// - Single item (`expr!(x)` or `expr!(x ASC)`): yields the concrete expression type (implements both `Expression` and `ExpressionCollection`).
/// - Multiple items (`expr!(a, b)`): yields `&[&dyn Expression]` (implements `ExpressionCollection` and `IntoIterator`).
///
/// Parentheses obey standard Rust precedence.
/// Ultimately, the drivers decide if and how these expressions are translated into the specific query language.
///
/// *Examples:*
/// ```ignore
/// use tank::expr;
/// let condition = expr!(User::age > 18 && User::active == true);
/// let rust_articles = expr!(Post::title == "Rust%" as LIKE);
/// let projection = expr!(User::city, COUNT(*) as population);
/// let ordering = expr!(User::age DESC, User::name ASC);
/// ```
pub fn expr(input: TokenStream) -> TokenStream {
    let input = flag_evaluated(input.into());
    let ExprList { items } = match parse2(input) {
        Ok(list) => list,
        Err(error) => return error.into_compile_error().into(),
    };
    let mut generated = Vec::with_capacity(items.len());
    let mut errors: Option<Error> = None;
    for item in &items {
        match decode_expression(&item.expr) {
            Ok(expr) => generated.push(match &item.order {
                Some(order) => quote! {
                    ::tank::Ordered {
                        order: #order,
                        expression: #expr,
                    }
                },
                None => expr,
            }),
            Err(error) => match &mut errors {
                Some(acc) => acc.combine(error),
                None => errors = Some(error),
            },
        }
    }
    if let Some(error) = errors {
        let error = error.into_compile_error();
        return quote!({ #error }).into();
    }
    match generated.as_slice() {
        [] => quote!(::tank::NA),
        [single] => quote!(#single),
        many => quote!(&[ #( &#many as &dyn ::tank::Expression ),* ]),
    }
    .into()
}
