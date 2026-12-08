use crate::{decode_expression::decode_expression, frag_evaluated::flag_evaluated};
use proc_macro2::{TokenStream, TokenTree};
use quote::{TokenStreamExt, quote};
use syn::{
    Error, Expr, Ident, Path, Result, Token, custom_keyword, parenthesized,
    parse::{Parse, ParseBuffer, ParseStream, discouraged::Speculative},
    parse2,
    token::Paren,
};
use tank_core::{JoinType, take_until};

pub(crate) struct JoinParsed(pub(crate) TokenStream);

impl JoinParsed {
    fn parse_rhs(original: ParseStream, join: JoinType, lhs: TokenStream) -> Result<TokenStream> {
        let input = original.fork();
        let (rhs, on, expr_type, chained_join) = {
            custom_keyword!(ON);
            let (rhs, (on, chained_join)) = take_until!(
                input,
                ParseBuffer::parse::<ON>,
                ParseBuffer::parse::<JoinType>,
            );
            let rhs = if rhs.is_empty() {
                let span = on.as_ref().map_or_else(|| original.span(), |kw| kw.span);
                return Err(Error::new(
                    span,
                    "Expected a table or nested join after the join keyword",
                ));
            } else {
                parse2::<JoinMemberParsed>(rhs)?
            };
            let (expr, expr_type, chained_join) = if let Some(on) = on {
                let (expr, chained_join) = take_until!(input, ParseBuffer::parse::<JoinType>);
                if expr.is_empty() {
                    return Err(Error::new(
                        on.span,
                        "Expected a condition expression after `ON`",
                    ));
                }
                let flagged = flag_evaluated(expr);
                let parsed = decode_expression(&parse2::<Expr>(flagged)?)?;
                (quote! { Some(#parsed) }, quote! { _ }, chained_join)
            } else {
                (quote! { None }, quote! { ::tank::NA }, chained_join)
            };
            (rhs, expr, expr_type, chained_join)
        };
        let rhs = rhs.0;
        let result = quote! {
            ::tank::Join::<_, _, #expr_type> {
                join: #join,
                lhs: #lhs,
                rhs: #rhs,
                on: #on,
            }
        };
        original.advance_to(&input);
        if let Some(chained) = chained_join {
            Self::parse_rhs(original, chained, result)
        } else {
            Ok(result)
        }
    }
}

impl Parse for JoinParsed {
    fn parse(original: ParseStream) -> Result<Self> {
        let input = original.fork();

        if original.peek(Paren) {
            let attempt = input.fork();
            let content;
            parenthesized!(content in attempt);
            if attempt.is_empty() {
                original.advance_to(&attempt);
                return Self::parse(&content);
            }
        }

        let (lhs, join) = take_until!(input, ParseBuffer::parse::<JoinType>);
        let Some(join) = join else {
            return Err(if lhs.is_empty() {
                original.error("Expected to find join keywords in the input")
            } else {
                Error::new_spanned(lhs, "Expected a join keyword after this table")
            });
        };
        if lhs.is_empty() {
            return Err(original.error("Expected a table or nested join before the join keyword"));
        }
        let lhs = parse2::<JoinMemberParsed>(lhs)?.0;
        let parsed = Self::parse_rhs(&input, join, lhs)?;

        original.advance_to(&input);
        Ok(Self(parsed))
    }
}

struct JoinMemberParsed(TokenStream);

impl Parse for JoinMemberParsed {
    fn parse(input: ParseStream) -> Result<Self> {
        if input.peek(Paren) {
            return Ok(Self(input.parse::<JoinParsed>()?.0));
        }
        let table_ref = if input.peek(Token![#]) {
            input.parse::<Token![#]>()?;
            let var: Ident = input.parse()?;
            quote! { ::tank::TableRef::from(#var) }
        } else {
            let table: Path = input
                .parse()
                .map_err(|_| input.error("Expected a table or some nested join"))?;
            if input.peek(Token![.]) {
                input.parse::<Token![.]>()?;
                let Some(schema) = table.get_ident() else {
                    return Err(Error::new_spanned(
                        &table,
                        "Expected a schema identifier before `.`",
                    ));
                };
                let name = input.parse::<Ident>()?;
                quote! { ::tank::TableRef::from((stringify!(#schema), stringify!(#name))) }
            } else {
                quote! { <#table as ::tank::Entity>::table() }
            }
        };
        if input.peek(Ident) {
            let alias = input.parse::<Ident>()?;
            Ok(Self(
                quote! { #table_ref.with_alias(stringify!(#alias).into()) },
            ))
        } else {
            Ok(Self(table_ref))
        }
    }
}
