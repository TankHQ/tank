use proc_macro2::TokenStream;
use quote::{ToTokens, quote};
use syn::{
    BinOp, Block, Error, Expr, ExprGroup, ExprLit, ExprMacro, ExprPath, Ident, Lit, LitStr, Macro,
    Member, Pat, Result, ReturnType, Stmt, Token, Type, TypePath, UnOp,
    parse::{Parse, ParseStream},
    spanned::Spanned,
};
use tank_core::{Order, decode_type, matches_path};

pub(crate) struct ExprList {
    pub(crate) items: Vec<ExprItem>,
}

impl Parse for ExprList {
    fn parse(input: ParseStream) -> Result<Self> {
        Ok(Self {
            items: input
                .parse_terminated(ExprItem::parse, Token![,])?
                .into_iter()
                .collect(),
        })
    }
}

pub(crate) struct ExprItem {
    pub(crate) expr: Expr,
    pub(crate) order: Option<Order>,
}

impl Parse for ExprItem {
    fn parse(input: ParseStream) -> Result<Self> {
        let expr = input.parse::<Expr>()?;
        let order = if input.peek(Ident) {
            let ident = input.parse::<Ident>()?;
            if ident == "ASC" {
                Some(Order::ASC)
            } else if ident == "DESC" {
                Some(Order::DESC)
            } else {
                return Err(Error::new(
                    ident.span(),
                    format!(
                        "Unexpected keyword `{ident}` after expression, use either `ASC` or `DESC`"
                    ),
                ));
            }
        } else {
            None
        };
        Ok(Self { expr, order })
    }
}

fn unwrap_group(expr: &Expr) -> &Expr {
    match expr {
        Expr::Group(v) => &*v.expr,
        _ => expr,
    }
}

/// The single expression of a `CASE` branch body: `{ expr }`.
fn decode_branch(block: &Block) -> Result<TokenStream> {
    match block.stmts.as_slice() {
        [Stmt::Expr(expr, None)] => decode_expression(expr),
        [Stmt::Expr(_, Some(semi))] => Err(Error::new_spanned(
            semi,
            "Unexpected semicolon in CASE branch expression",
        )),
        _ => Err(Error::new_spanned(
            block,
            format!(
                "A CASE branch must contain exactly one expression, found `{}`",
                block.to_token_stream()
            ),
        )),
    }
}

/// The values a `match` arm pattern compares against: literals, paths, `#variables` and `a | b`.
fn decode_patterns(pat: &Pat, out: &mut Vec<TokenStream>) -> Result<()> {
    match pat {
        Pat::Or(v) => v
            .cases
            .iter()
            .try_for_each(|case| decode_patterns(case, out)),
        Pat::Paren(v) => decode_patterns(&v.pat, out),
        Pat::Guard(g) => {
            let mut tokens = g.if_token.to_token_stream();
            g.guard.to_tokens(&mut tokens);
            Err(Error::new_spanned(
                tokens,
                "CASE arms cannot have guards, use `if .. else` for conditions",
            ))
        }
        Pat::Path(v) if v.path.is_ident("NULL") => Err(Error::new_spanned(
            v,
            "`NULL` never compares equal in a CASE, use `if value == NULL { .. }` instead",
        )),
        Pat::Lit(v) => {
            out.push(decode_expression(&Expr::Lit(v.clone()))?);
            Ok(())
        }
        Pat::Path(v) => {
            out.push(decode_expression(&Expr::Path(v.clone()))?);
            Ok(())
        }
        Pat::Macro(v) => {
            out.push(decode_expression(&Expr::Macro(v.clone()))?);
            Ok(())
        }
        _ => Err(Error::new_spanned(
            pat,
            format!(
                "Unsupported CASE pattern `{}`, expected literals, paths, `#variables` or `a | b`",
                pat.to_token_stream()
            ),
        )),
    }
}

fn case_tokens(
    value: Option<TokenStream>,
    when: Vec<(TokenStream, TokenStream)>,
    otherwise: Option<TokenStream>,
) -> TokenStream {
    let value = match value {
        Some(v) => quote!(Some(&#v as &dyn ::tank::Expression)),
        None => quote!(None),
    };
    let when = when.iter().map(|(when, then)| {
        quote!((&#when as &dyn ::tank::Expression, &#then as &dyn ::tank::Expression))
    });
    let otherwise = match otherwise {
        Some(v) => quote!(Some(&#v as &dyn ::tank::Expression)),
        None => quote!(None),
    };
    quote! {
        ::tank::Case {
            value: #value,
            when: &[#(#when),*],
            otherwise: #otherwise,
        }
    }
}

pub fn decode_expression(expr: &Expr) -> Result<TokenStream> {
    Ok(match expr {
        Expr::Binary(expr_binary) => {
            let lhs = expr_binary.left.as_ref();
            let mut rhs = expr_binary.right.as_ref();
            let op = expr_binary.op;
            let op = match expr_binary.op {
                BinOp::Add(..) => quote! { ::tank::BinaryOpType::Addition },
                BinOp::Sub(..) => quote! { ::tank::BinaryOpType::Subtraction },
                BinOp::Mul(..) => quote! { ::tank::BinaryOpType::Multiplication },
                BinOp::Div(..) => quote! { ::tank::BinaryOpType::Division },
                BinOp::Rem(..) => quote! { ::tank::BinaryOpType::Remainder },
                BinOp::And(..) => quote! { ::tank::BinaryOpType::And },
                BinOp::Or(..) => quote! { ::tank::BinaryOpType::Or },
                BinOp::BitAnd(..) => quote! { ::tank::BinaryOpType::BitwiseAnd },
                BinOp::BitOr(..) => quote! { ::tank::BinaryOpType::BitwiseOr },
                BinOp::Shl(..) => quote! { ::tank::BinaryOpType::ShiftLeft },
                BinOp::Shr(..) => quote! { ::tank::BinaryOpType::ShiftRight },
                BinOp::Eq(..) | BinOp::Ne(..) => {
                    let is_eq = matches!(op, BinOp::Eq(..));
                    let mut result = if is_eq {
                        quote! { ::tank::BinaryOpType::Equal }
                    } else {
                        quote! { ::tank::BinaryOpType::NotEqual }
                    };
                    if let Expr::Cast(cast) = unwrap_group(expr_binary.right.as_ref()) {
                        if let Type::Path(TypePath { path, .. }) = cast.ty.as_ref()
                            && let Some(identifier) = path.get_ident()
                        {
                            if identifier == "IN" {
                                rhs = &cast.expr;
                                result = if is_eq {
                                    quote! { ::tank::BinaryOpType::In }
                                } else {
                                    quote! { ::tank::BinaryOpType::NotIn }
                                };
                            } else if identifier == "IS" {
                                rhs = &cast.expr;
                                result = if is_eq {
                                    quote! { ::tank::BinaryOpType::Is }
                                } else {
                                    quote! { ::tank::BinaryOpType::IsNot }
                                };
                            } else if identifier == "LIKE" {
                                rhs = &cast.expr;
                                result = if is_eq {
                                    quote! { ::tank::BinaryOpType::Like }
                                } else {
                                    quote! { ::tank::BinaryOpType::NotLike }
                                };
                            } else if identifier == "REGEXP" {
                                rhs = &cast.expr;
                                result = if is_eq {
                                    quote! { ::tank::BinaryOpType::Regexp }
                                } else {
                                    quote! { ::tank::BinaryOpType::NotRegexp }
                                };
                            } else if identifier == "GLOB" {
                                rhs = &cast.expr;
                                result = if is_eq {
                                    quote! { ::tank::BinaryOpType::Glob }
                                } else {
                                    quote! { ::tank::BinaryOpType::NotGlob }
                                };
                            }
                        }
                    } else if let Expr::Path(ExprPath { path, .. }) = expr_binary.right.as_ref()
                        && path.is_ident("NULL")
                    {
                        result = if is_eq {
                            quote! { ::tank::BinaryOpType::Is }
                        } else {
                            quote! { ::tank::BinaryOpType::IsNot }
                        };
                    }
                    result
                }
                BinOp::Lt(..) => quote! { ::tank::BinaryOpType::Less },
                BinOp::Le(..) => quote! { ::tank::BinaryOpType::LessEqual },
                BinOp::Ge(..) => quote! { ::tank::BinaryOpType::GreaterEqual },
                BinOp::Gt(..) => quote! { ::tank::BinaryOpType::Greater },
                BinOp::AddAssign(..)
                | BinOp::SubAssign(..)
                | BinOp::MulAssign(..)
                | BinOp::DivAssign(..)
                | BinOp::RemAssign(..)
                | BinOp::BitAndAssign(..)
                | BinOp::BitOrAssign(..)
                | BinOp::ShlAssign(..)
                | BinOp::ShrAssign(..) => {
                    let inner_op = match expr_binary.op {
                        BinOp::AddAssign(..) => quote! { ::tank::BinaryOpType::Addition },
                        BinOp::SubAssign(..) => quote! { ::tank::BinaryOpType::Subtraction },
                        BinOp::MulAssign(..) => quote! { ::tank::BinaryOpType::Multiplication },
                        BinOp::DivAssign(..) => quote! { ::tank::BinaryOpType::Division },
                        BinOp::RemAssign(..) => quote! { ::tank::BinaryOpType::Remainder },
                        BinOp::BitAndAssign(..) => quote! { ::tank::BinaryOpType::BitwiseAnd },
                        BinOp::BitOrAssign(..) => quote! { ::tank::BinaryOpType::BitwiseOr },
                        BinOp::ShlAssign(..) => quote! { ::tank::BinaryOpType::ShiftLeft },
                        _ => quote! { ::tank::BinaryOpType::ShiftRight },
                    };
                    let lhs = decode_expression(lhs)?;
                    let rhs = decode_expression(rhs)?;
                    return Ok(quote! {
                        ::tank::BinaryOp {
                            op: ::tank::BinaryOpType::Assignment,
                            lhs: #lhs,
                            rhs: ::tank::BinaryOp {
                                op: #inner_op,
                                lhs: #lhs,
                                rhs: #rhs,
                            },
                        }
                    });
                }
                other => return Err(Error::new_spanned(other, "Unexpected binary operator")),
            };
            let lhs = decode_expression(lhs)?;
            let rhs = decode_expression(rhs)?;
            quote! {
                ::tank::BinaryOp {
                    op: #op,
                    lhs: #lhs,
                    rhs: #rhs,
                }
            }
        }
        Expr::Assign(v) => {
            let lhs = decode_expression(&v.left)?;
            let rhs = decode_expression(&v.right)?;
            quote! {
                ::tank::BinaryOp {
                    op: ::tank::BinaryOpType::Assignment,
                    lhs: #lhs,
                    rhs: #rhs,
                }
            }
        }
        Expr::Index(v) => {
            let lhs = decode_expression(&v.expr)?;
            let rhs = decode_expression(&v.index)?;
            quote! {
                ::tank::BinaryOp {
                    op: ::tank::BinaryOpType::Indexing,
                    lhs: #lhs,
                    rhs: #rhs,
                }
            }
        }
        Expr::Cast(cast) => {
            let lhs = decode_expression(&cast.expr)?;
            let rhs = match cast.ty.as_ref() {
                Type::Path(TypePath { path, .. }) => decode_expression(&Expr::Path(ExprPath {
                    attrs: Default::default(),
                    qself: None,
                    path: path.clone(),
                }))?,
                other => {
                    return Err(Error::new_spanned(
                        other,
                        "Unexpected cast type, cast can only be a type or the special keywords: `IS`, `LIKE`, `REGEXP`, `GLOB`",
                    ));
                }
            };
            quote! {
                ::tank::BinaryOp {
                    op: ::tank::BinaryOpType::Alias,
                    lhs: #lhs,
                    rhs: #rhs,
                }
            }
        }
        Expr::Unary(v) => {
            let op = match v.op {
                UnOp::Not(..) => quote! { ::tank::UnaryOpType::Not },
                UnOp::Neg(..) => quote! { ::tank::UnaryOpType::Negative },
                other => {
                    return Err(Error::new_spanned(
                        other,
                        format!("Unsupported operator `{}`", other.to_token_stream()),
                    ));
                }
            };
            let arg = decode_expression(v.expr.as_ref())?;
            quote! {
                ::tank::UnaryOp {
                    op: #op,
                    arg: #arg,
                }
            }
        }
        Expr::Call(v) => {
            let Expr::Path(ExprPath { path, .. }) = v.func.as_ref() else {
                return Err(Error::new_spanned(
                    &v.func,
                    format!(
                        "Function `{}` must be a path or some identifier",
                        v.to_token_stream()
                    ),
                ));
            };
            if path.is_ident("CAST")
                && v.args.len() == 1
                && let Some(Expr::Cast(cast)) = v.args.first()
            {
                let lhs = decode_expression(&cast.expr)?;
                let rhs = match cast.ty.as_ref() {
                    Type::Path(..) => decode_type(&cast.ty)?.value.into_token_stream(),
                    other => {
                        return Err(Error::new_spanned(
                            other,
                            "Unexpected cast type, cast can only be a Rust valid type (check tank::Value)",
                        ));
                    }
                };
                quote! {
                    ::tank::BinaryOp {
                        op: ::tank::BinaryOpType::Cast,
                        lhs: #lhs,
                        rhs: ::tank::Operand::Type(#rhs),
                    }
                }
            } else {
                let args = v
                    .args
                    .iter()
                    .map(decode_expression)
                    .collect::<Result<Vec<_>>>()?;
                let path = path.into_token_stream().to_string();
                quote! { ::tank::Operand::Call(&#path, &[#(&#args),*]) }
            }
        }
        Expr::Lit(ExprLit { lit: v, .. }) => match v {
            Lit::Bool(v) => quote! { ::tank::Operand::LitBool(#v) },
            Lit::Int(v) => {
                let value = v.base10_parse::<i128>()?;
                quote! { ::tank::Operand::LitInt(#value) }
            }
            Lit::Float(v) => quote! { ::tank::Operand::LitFloat(#v as _) },
            Lit::Str(v) => quote! { ::tank::Operand::LitStr(#v) },
            Lit::Char(v) => {
                let s = LitStr::new(&v.value().to_string(), v.span());
                quote! { ::tank::Operand::LitStr(#s) }
            }
            other => {
                return Err(Error::new_spanned(
                    other,
                    format!(
                        "Unexpected literal `{}` in a SQL expression",
                        other.to_token_stream()
                    ),
                ));
            }
        },
        Expr::Macro(ExprMacro {
            mac: Macro { path, tokens, .. },
            ..
        }) => {
            if matches_path(path, &["tank", "evaluated"]) {
                quote! { ::tank::Operand::Variable(::tank::AsValue::as_value(#tokens)) }
            } else if matches_path(path, &["tank", "asterisk"]) {
                quote! { ::tank::Operand::Asterisk }
            } else if matches_path(path, &["tank", "question_mark"]) {
                quote! { ::tank::Operand::QuestionMark }
            } else {
                quote! { #path!(#tokens) }
            }
        }
        // `if a { x } else if b { y } else { z }` is `CASE WHEN a THEN x WHEN b THEN y ELSE z END`.
        Expr::If(_) => {
            let mut when = Vec::new();
            let mut current = expr;
            let otherwise = loop {
                match current {
                    Expr::If(v) => {
                        when.push((decode_expression(&v.cond)?, decode_branch(&v.then_branch)?));
                        match &v.else_branch {
                            Some((_, branch)) => current = branch,
                            None => break None,
                        }
                    }
                    Expr::Block(v) => break Some(decode_branch(&v.block)?),
                    _ => break Some(decode_expression(current)?),
                }
            };
            case_tokens(None, when, otherwise)
        }
        // `match v { 1 => x, 2 | 3 => y, _ => z }` is `CASE v WHEN 1 THEN x WHEN 2 THEN y WHEN 3 THEN y ELSE z END`.
        Expr::Match(v) => {
            let mut when = Vec::new();
            let mut otherwise = None;
            for (i, arm) in v.arms.iter().enumerate() {
                if let Pat::Guard(g) = &arm.pat {
                    let mut tokens = g.if_token.to_token_stream();
                    g.guard.to_tokens(&mut tokens);
                    return Err(Error::new_spanned(
                        tokens,
                        "CASE arms cannot have guards, use `if .. else` for conditions",
                    ));
                }
                let then = decode_expression(&arm.body)?;
                if let Pat::Wild(..) = arm.pat {
                    if i + 1 != v.arms.len() {
                        return Err(Error::new_spanned(
                            &arm.pat,
                            "The `_` arm of a CASE must be the last one",
                        ));
                    }
                    otherwise = Some(then);
                    continue;
                }
                let mut values = Vec::new();
                decode_patterns(&arm.pat, &mut values)?;
                when.extend(values.into_iter().map(|value| (value, then.clone())));
            }
            case_tokens(Some(decode_expression(&v.expr)?), when, otherwise)
        }
        Expr::Block(v) => decode_branch(&v.block)?,
        Expr::Closure(v) => {
            v.modifiers.require_empty()?;
            if let Some(lifetimes) = &v.lifetimes {
                return Err(Error::new_spanned(
                    lifetimes,
                    "Lambda expressions do not support lifetime binders",
                ));
            }
            if let Some(constness) = &v.constness {
                return Err(Error::new_spanned(
                    constness,
                    "Lambda expressions do not support `const`",
                ));
            }
            if let Some(asyncness) = &v.asyncness {
                return Err(Error::new_spanned(
                    asyncness,
                    "Lambda expressions do not support `async`",
                ));
            }
            if let Some(capture) = &v.capture {
                return Err(Error::new_spanned(
                    capture,
                    "Lambda expressions do not support `move`",
                ));
            }
            if !matches!(v.output, ReturnType::Default) {
                return Err(Error::new_spanned(
                    &v.output,
                    "Lambda expressions do not support explicit return types",
                ));
            }
            let params = v
                .inputs
                .iter()
                .map(|pat| match pat {
                    Pat::Ident(ident)
                        if ident.attrs.is_empty()
                            && ident.by_ref.is_none()
                            && ident.mutability.is_none()
                            && ident.subpat.is_none() =>
                    {
                        Ok(LitStr::new(&ident.ident.to_string(), ident.ident.span()))
                    }
                    Pat::Wild(wild) => Ok(LitStr::new("_", wild.span())),
                    _ => Err(Error::new_spanned(
                        pat,
                        format!(
                            "Lambda parameters must be plain identifiers, found `{}`",
                            pat.to_token_stream()
                        ),
                    )),
                })
                .collect::<Result<Vec<_>>>()?;
            let body = decode_expression(&v.body)?;
            quote! { ::tank::Operand::Lambda(&[#(#params),*], &#body) }
        }
        Expr::MethodCall(v) => {
            let method = v.method.to_string();
            if (method == "__tank_json" || method == "__tank_json_text") && v.args.len() == 1 {
                let mut receiver = v.receiver.as_ref();
                loop {
                    match receiver {
                        Expr::Group(g) => receiver = &g.expr,
                        Expr::Paren(p) => receiver = &p.expr,
                        _ => break,
                    }
                }
                if let Expr::MethodCall(inner) = receiver
                    && inner.method == "__tank_json_text"
                {
                    let mut tokens = v.method.to_token_stream();
                    v.args.to_tokens(&mut tokens);
                    return Err(Error::new_spanned(
                        tokens,
                        "Cannot access a JSON key after `->>` (which extracts text). Use `->` for intermediate steps",
                    ));
                }
                let op = if method == "__tank_json" {
                    quote! { ::tank::BinaryOpType::JsonAccess }
                } else {
                    quote! { ::tank::BinaryOpType::JsonAccessText }
                };
                let lhs = decode_expression(&v.receiver)?;
                let rhs = decode_expression(&v.args[0])?;
                quote! {
                    ::tank::BinaryOp {
                        op: #op,
                        lhs: #lhs,
                        rhs: #rhs,
                    }
                }
            } else {
                let mut tokens = v.dot_token.to_token_stream();
                v.method.to_tokens(&mut tokens);
                v.paren_token.surround(&mut tokens, |t| v.args.to_tokens(t));
                return Err(Error::new_spanned(
                    tokens,
                    format!(
                        "Unsupported method call `{}` in SQL expression",
                        v.to_token_stream()
                    ),
                ));
            }
        }
        Expr::Paren(v) => decode_expression(&v.expr)?,
        Expr::Path(ExprPath { path, .. }) => {
            if let Some(ident) = path.get_ident() {
                if ident == "NULL" {
                    quote!(::tank::Operand::Null)
                } else {
                    let v = LitStr::new(&ident.to_string(), ident.span());
                    quote!(::tank::Operand::LitIdent(#v))
                }
            } else {
                quote! { #path }
            }
        }
        Expr::Field(v) => {
            let mut current = expr;
            let mut fields = Vec::new();
            while let Expr::Field(field) = current {
                match &field.member {
                    Member::Named(ident) => fields.push(ident.to_string()),
                    other => {
                        return Err(Error::new_spanned(
                            other,
                            format!(
                                "Unexpected field expression `{}`, it should use named fields like `table.column` or `Entity::column.field`",
                                v.to_token_stream()
                            ),
                        ));
                    }
                }
                current = unwrap_group(&field.base);
            }
            if let Expr::Path(path) = current
                && let Some(ident) = path.path.get_ident()
            {
                fields.push(ident.to_string());
                let segments = fields.into_iter().rev().collect::<Vec<_>>();
                quote! { ::tank::Operand::LitField(&[#(#segments),*]) }
            } else {
                let mut acc = decode_expression(current)?;
                for field in fields.into_iter().rev() {
                    acc = quote! {
                        ::tank::BinaryOp {
                            op: ::tank::BinaryOpType::FieldAccess,
                            lhs: #acc,
                            rhs: ::tank::Operand::LitIdent(#field),
                        }
                    };
                }
                acc
            }
        }
        Expr::Array(v) => {
            let cells = v
                .elems
                .iter()
                .map(decode_expression)
                .collect::<Result<Vec<_>>>()?;
            quote! { ::tank::Operand::LitList(&[#(&#cells as &dyn ::tank::Expression),*]) }
        }
        Expr::Tuple(v) => {
            let cells = v
                .elems
                .iter()
                .map(decode_expression)
                .collect::<Result<Vec<_>>>()?;
            quote! { ::tank::Operand::LitTuple(&[#(&#cells as &dyn ::tank::Expression),*]) }
        }
        Expr::Group(ExprGroup { expr, .. }) => decode_expression(expr)?,
        _ => {
            return Err(Error::new_spanned(
                expr,
                format!("Unexpected expression `{}`", expr.to_token_stream()),
            ));
        }
    })
}
