use syn::{
    Error, Expr, Ident, Result, Token,
    parse::{Parse, ParseStream},
};
use tank_core::Order;

pub(crate) struct ColList {
    pub(crate) cols: Vec<ColItem>,
}

impl Parse for ColList {
    fn parse(input: ParseStream) -> Result<Self> {
        Ok(ColList {
            cols: input
                .parse_terminated(ColItem::parse, Token![,])?
                .into_iter()
                .collect(),
        })
    }
}

pub(crate) struct ColItem {
    pub(crate) expr: Expr,
    pub(crate) order: Option<Order>,
}

impl Parse for ColItem {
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
                        "Unexpected keyword `{ident}` after column, use either `ASC` or `DESC`"
                    ),
                ));
            }
        } else {
            None
        };
        Ok(ColItem { expr, order })
    }
}
