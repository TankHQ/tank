use crate::frag_evaluated::flag_evaluated;
use proc_macro2::{TokenStream, TokenTree};
use quote::{TokenStreamExt, quote};
use syn::{
    Expr, Ident, Path, Result, Token, custom_keyword, parenthesized,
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
            let Ok(rhs) = parse2::<JoinMemberParsed>(rhs) else {
                return Err(input.error(
                    "Expected to find a right hand side after the join, a table or a nested join",
                ));
            };
            let (expr, expr_type, chained_join) = if on.is_some() {
                let (expr, chained_join) = take_until!(input, ParseBuffer::parse::<JoinType>);
                let flagged = flag_evaluated(expr);
                let Ok(expr) = parse2::<Expr>(flagged) else {
                    return Err(input.error("Expected to find a valid expression after `ON`"));
                };
                (
                    quote! { Some(::tank::expr!(#expr)) },
                    quote! { _ },
                    chained_join,
                )
            } else {
                (quote! { None }, quote! { () }, chained_join)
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
            return Err(input.error("Expected to find join keywords in the input"));
        };
        let lhs = parse2::<JoinMemberParsed>(lhs)?.0;
        let parsed = Self::parse_rhs(&input, join, lhs)?;

        original.advance_to(&input);
        Ok(Self(parsed))
    }
}

struct JoinMemberParsed(TokenStream);

impl Parse for JoinMemberParsed {
    fn parse(input: ParseStream) -> Result<Self> {
        if let Ok(join) = input.parse::<JoinParsed>() {
            return Ok(Self(join.0));
        }
        let table_ref = if input.peek(Token![#]) {
            input.parse::<Token![#]>()?;
            let var: Ident = input.parse()?;
            quote! { ::tank::TableRef::from(#var) }
        } else {
            let table: Path = if let Ok(table) = input.parse::<Path>() {
                table
            } else if let Ok(table) = input.parse::<Ident>() {
                table.into()
            } else {
                return Err(input.error("Expected a table or some nested join"));
            };
            if input.peek(Token![.]) {
                input.parse::<Token![.]>()?;
                let Some(schema) = table.get_ident() else {
                    return Err(input.error("Expected a schema identifier before `.`"));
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
