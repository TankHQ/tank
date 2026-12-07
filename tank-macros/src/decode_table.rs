use crate::decode_column::{ColumnMetadata, decode_column};
use convert_case::{Case, Casing};
use quote::ToTokens;
use syn::{Error, Expr, ExprLit, ExprPath, ItemStruct, Lit, LitStr, Result};
use tank_core::{PrimaryKeyType, matches_path};

pub(crate) struct TableMetadata {
    pub(crate) columns: Vec<ColumnMetadata>,
    pub(crate) name: String,
    pub(crate) item: ItemStruct,
    pub(crate) schema: String,
    pub(crate) primary_key: Vec<usize>,
    pub(crate) unique: Vec<Vec<usize>>,
}

fn decode_set_columns<'a, I: Iterator<Item = &'a ColumnMetadata> + Clone>(
    item: &ItemStruct,
    col: &Expr,
    columns: I,
) -> Result<Vec<usize>> {
    Ok(match col {
        Expr::Lit(ExprLit {
            lit: Lit::Str(lit), ..
        }) => {
            let name = lit.value();
            let Some((i, _)) = columns.enumerate().find(|(_, c)| c.name == name) else {
                return Err(Error::new_spanned(
                    lit,
                    format!("Column `{name}` does not exist in the table"),
                ));
            };
            vec![i]
        }
        Expr::Path(ExprPath { path, .. }) => {
            let Some((i, _)) = columns.enumerate().find(|(_, c)| {
                let c = c.ident.to_string();
                matches_path(path, &["Self", &c])
                    || matches_path(path, &[&item.ident.to_string(), &c])
            }) else {
                return Err(Error::new_spanned(
                    path,
                    format!(
                        "Field `{}` does not exist in the entity",
                        path.to_token_stream()
                    ),
                ));
            };
            vec![i]
        }
        Expr::Tuple(tuple) => {
            let mut result = Vec::with_capacity(tuple.elems.len());
            for elem in &tuple.elems {
                let decoded = decode_set_columns(item, elem, columns.clone())?;
                if decoded.len() != 1 {
                    return Err(Error::new_spanned(
                        elem,
                        "Fields list inside tuple must either be a string literal column name or a column reference path",
                    ));
                }
                result.extend(decoded);
            }
            result
        }
        _ => {
            return Err(Error::new_spanned(col, "Unexpected column set"));
        }
    })
}

pub fn decode_table(item: ItemStruct) -> Result<TableMetadata> {
    let mut columns = Vec::new();
    let mut errors: Option<Error> = None;
    for field in &item.fields {
        match decode_column(field) {
            Ok(col) if !col.ignored => columns.push(col),
            Ok(_) => {}
            Err(error) => match &mut errors {
                Some(acc) => acc.combine(error),
                None => errors = Some(error),
            },
        }
    }
    if let Some(error) = errors {
        return Err(error);
    }
    let mut name = item.ident.to_string().to_case(Case::Snake);
    let mut schema = String::new();
    let mut primary_key: Vec<_> = columns
        .iter()
        .enumerate()
        .filter_map(|(i, c)| (c.primary_key != PrimaryKeyType::None).then_some(i))
        .collect();
    let mut unique = vec![];
    if name.starts_with('_') {
        name.remove(0);
    }
    for attr in &item.attrs {
        if attr.path().is_ident("tank") {
            attr.parse_nested_meta(|arg| {
                if arg.path.is_ident("name") {
                    name = arg.value()?.parse::<LitStr>()?.value();
                } else if arg.path.is_ident("schema") {
                    schema = arg.value()?.parse::<LitStr>()?.value();
                } else if arg.path.is_ident("primary_key") {
                    let expr = arg.value()?.parse::<Expr>()?;
                    let cols_ids = decode_set_columns(&item, &expr, columns.iter())?;
                    if let Some(column) = columns
                        .iter()
                        .find(|c| c.primary_key != PrimaryKeyType::None)
                    {
                        return Err(arg.error(format!(
                            "Column `{}` cannot be declared as a primary key while the table also specifies one",
                            column.name
                        )));
                    }
                    if !primary_key.is_empty() {
                        return Err(arg.error("Primary key attribute can appear just once on a table"));
                    }
                    primary_key = cols_ids;
                } else if arg.path.is_ident("unique") {
                    let expr = arg.value()?.parse::<Expr>()?;
                    unique.push(decode_set_columns(&item, &expr, columns.iter())?);
                } else {
                    return Err(arg.error(format!(
                        "Unknown attribute `{}` inside `#[tank(...)]`",
                        arg.path.to_token_stream()
                    )));
                }
                Ok(())
            })?;
        }
    }
    if !primary_key.is_empty() {
        let pk_type = if primary_key.len() == 1 {
            PrimaryKeyType::PrimaryKey
        } else {
            PrimaryKeyType::PartOfPrimaryKey
        };
        for pk in &primary_key {
            columns[*pk].primary_key = pk_type;
        }
    }
    Ok(TableMetadata {
        columns,
        name,
        item,
        schema,
        primary_key,
        unique,
    })
}
