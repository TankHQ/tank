use futures::future::Either;
use proc_macro2::TokenStream;
use quote::ToTokens;
use std::{
    collections::BTreeMap,
    fmt::{self, Debug},
};
use syn::{
    Error, Expr, ExprLit, Field, Ident, Lit, LitStr, Result, Token, Type, TypePath, parenthesized,
};
use tank_core::{Action, PrimaryKeyType, TypeDecoded, ValueOwned, decode_type, matches_path};

pub(crate) struct ColumnMetadata {
    pub(crate) ident: Ident,
    pub(crate) ignored: bool,
    pub(crate) ty: Type,
    pub(crate) name: String,
    pub(crate) type_override: BTreeMap<String, String>,
    pub(crate) conversion_type: Option<Type>,
    pub(crate) value: ValueOwned,
    pub(crate) nullable: bool,
    pub(crate) default: Option<TokenStream>,
    pub(crate) primary_key: PrimaryKeyType,
    pub(crate) clustering_key: bool,
    pub(crate) references: Option<Either<TokenStream, (String, String)>>,
    pub(crate) on_delete: Option<Action>,
    pub(crate) on_update: Option<Action>,
    pub(crate) unique: bool,
    pub(crate) comment: String,
}

impl Debug for ColumnMetadata {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ColumnMetadata")
            .field("ident", &self.ident)
            .field("ty", &"..")
            .field("name", &self.name)
            .field("type_override", &self.type_override)
            .field(
                "conversion_type",
                &self.conversion_type.to_token_stream().to_string(),
            )
            .field("value", &self.value)
            .field("nullable", &self.nullable)
            .field("default", &self.default)
            .field("primary_key", &self.primary_key)
            .field("clustering_key", &self.clustering_key)
            .field("references", &self.references)
            .field("on_delete", &self.on_delete)
            .field("on_update", &self.on_update)
            .field("unique", &self.unique)
            .field("comment", &self.comment)
            .finish()
    }
}

pub fn decode_column(field: &Field) -> Result<ColumnMetadata> {
    field.modifiers.require_empty()?;
    let Some(ident) = field.ident.clone() else {
        return Err(Error::new_spanned(field, "Entity fields must be named"));
    };
    let name = ident.to_string();
    let mut metadata = ColumnMetadata {
        ident,
        ignored: false,
        ty: field.ty.clone(),
        name,
        type_override: Default::default(),
        conversion_type: Default::default(),
        value: ValueOwned::Null,
        nullable: false,
        default: None,
        primary_key: PrimaryKeyType::None,
        clustering_key: false,
        references: None,
        on_delete: None,
        on_update: None,
        unique: false,
        comment: String::new(),
    };
    if metadata.name.starts_with('_') {
        metadata.name.remove(0);
    }
    for attr in &field.attrs {
        if attr.path().is_ident("tank") {
            attr.parse_nested_meta(|arg| {
                if arg.path.is_ident("ignore") {
                    metadata.ignored = true;
                } else if arg.path.is_ident("default") {
                    metadata.default = Some(arg.value()?.parse::<Expr>()?.into_token_stream());
                } else if arg.path.is_ident("name") {
                    metadata.name = arg.value()?.parse::<LitStr>()?.value();
                } else if arg.path.is_ident("type_override") {
                    let input = arg.value()?;
                    let content;
                    parenthesized!(content in input);
                    while !content.is_empty() {
                        let key = content.parse::<Ident>()?.to_string();
                        content.parse::<Token![=]>()?;
                        let value = content.parse::<LitStr>()?.value();
                        metadata.type_override.insert(key, value);
                        if !content.is_empty() {
                            content.parse::<Token![,]>()?;
                        }
                    }
                } else if arg.path.is_ident("conversion_type") {
                    metadata.conversion_type = Some(arg.value()?.parse::<Type>()?);
                } else if arg.path.is_ident("primary_key") {
                    metadata.primary_key = PrimaryKeyType::PrimaryKey;
                    metadata.nullable = false;
                } else if arg.path.is_ident("clustering_key") {
                    metadata.clustering_key = true;
                    metadata.nullable = false;
                } else if arg.path.is_ident("references") {
                    let expr = arg.value()?.parse::<Expr>()?;
                    let reference = match expr {
                        Expr::MethodCall(v) => {
                            let mut args = v.args.iter();
                            let (Some(only), None) = (args.next(), args.next()) else {
                                let msg = "Expected `references` to have a single column argument";
                                return Err(if v.args.is_empty() {
                                    Error::new(v.paren_token.span.join(), msg)
                                } else {
                                    Error::new_spanned(&v.args, msg)
                                });
                            };
                            Either::Right((
                                format!("{}.{}", v.receiver.to_token_stream(), v.method),
                                only.to_token_stream().to_string(),
                            ))
                        }
                        Expr::Call(v) => {
                            let mut args = v.args.iter();
                            let (Some(only), None) = (args.next(), args.next()) else {
                                let msg = "Expected `references` to have a single column argument";
                                return Err(if v.args.is_empty() {
                                    Error::new(v.paren_token.span.join(), msg)
                                } else {
                                    Error::new_spanned(&v.args, msg)
                                });
                            };
                            Either::Right((
                                v.func.to_token_stream().to_string(),
                                only.to_token_stream().to_string(),
                            ))
                        }
                        Expr::Path(v) => Either::Left(v.path.into_token_stream()),
                        other => {
                            return Err(Error::new_spanned(
                                &other,
                                "Unexpected syntax for `references`, use `MyEntity::column` or `schema.table_name(column_name)`",
                            ));
                        }
                    };
                    metadata.references = Some(reference);
                } else if arg.path.is_ident("on_delete") || arg.path.is_ident("on_update") {
                    let is_delete = arg.path.is_ident("on_delete");
                    let ident = arg.value()?.parse::<Ident>()?;
                    let action = match ident.to_string().as_str() {
                        "no_action" => Action::NoAction,
                        "restrict" => Action::Restrict,
                        "cascade" => Action::Cascade,
                        "set_null" => Action::SetNull,
                        "set_default" => Action::SetDefault,
                        _ => {
                            return Err(Error::new(
                                ident.span(),
                                "Expected one of `no_action`, `restrict`, `cascade`, `set_null`, `set_default`",
                            ));
                        }
                    };
                    if is_delete {
                        metadata.on_delete = Some(action);
                    } else {
                        metadata.on_update = Some(action);
                    }
                } else if arg.path.is_ident("unique") {
                    metadata.unique = true;
                } else {
                    return Err(arg.error(format!(
                        "Unknown attribute `{}` inside `#[tank(...)]`",
                        arg.path.to_token_stream()
                    )));
                }
                Ok(())
            })?;
        } else if attr.path().is_ident("doc")
            && let Ok(Expr::Lit(ExprLit {
                lit: Lit::Str(value),
                ..
            })) = attr.meta.require_name_value().map(|v| &v.value)
        {
            if !metadata.comment.is_empty() {
                metadata.comment.push('\n');
            }
            metadata.comment.push_str(value.value().trim());
        }
    }
    if !metadata.ignored {
        if let Some(conversion_type) = &metadata.conversion_type {
            let field_nullable = decode_type(&field.ty)
                .map(|decoded| decoded.nullable)
                .unwrap_or_else(|_| {
                    matches!(
                        &field.ty,
                        Type::Path(TypePath { path, .. })
                            if matches_path(path, &["std", "option", "Option"])
                    )
                });
            let conversion_nullable = decode_type(conversion_type)
                .map(|decoded| decoded.nullable)
                .unwrap_or(false);
            metadata.nullable = field_nullable || conversion_nullable;
        } else {
            let TypeDecoded { value, nullable } = match &field.ty {
                Type::Path(..) | Type::Array(..) => decode_type(&field.ty)?,
                Type::Reference(v) => decode_type(&v.elem)?,
                Type::Ptr(v) => decode_type(&v.elem)?,
                _ => Default::default(),
            };
            metadata.value = value;
            metadata.nullable = nullable;
        }
    }
    Ok(metadata)
}
