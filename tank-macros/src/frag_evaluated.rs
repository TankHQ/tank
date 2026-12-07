use proc_macro2::{Delimiter, Group, Ident, Punct, Spacing, Span, TokenStream, TokenTree};
use quote::{quote, quote_spanned};

fn spanned_group(delimiter: Delimiter, stream: TokenStream, span: Span) -> TokenTree {
    let mut group = Group::new(delimiter, stream);
    group.set_span(span);
    TokenTree::Group(group)
}

fn parse_arrow_rhs(tokens: &[TokenTree], start: usize) -> Option<(TokenStream, usize)> {
    let first = tokens.get(start)?;
    match first {
        // `#var` or `#(expr)`
        TokenTree::Punct(p) if p.as_char() == '#' && p.spacing() == Spacing::Alone => {
            let next = tokens.get(start + 1)?;
            Some((
                quote_spanned!(p.span()=> ::tank::evaluated!(#next)),
                start + 2,
            ))
        }
        // `?`
        TokenTree::Punct(p) if p.as_char() == '?' => Some((
            quote_spanned!(p.span()=> ::tank::question_mark!()),
            start + 1,
        )),
        // Negative literal `-1`
        TokenTree::Punct(p) if p.as_char() == '-' => {
            let lit @ TokenTree::Literal(_) = tokens.get(start + 1)? else {
                return None;
            };
            Some((quote!(#p #lit), start + 2))
        }
        // String or integer literal
        TokenTree::Literal(_) => Some((TokenStream::from(first.clone()), start + 1)),
        // Parenthesized expression `(expr)`
        TokenTree::Group(g) if g.delimiter() == Delimiter::Parenthesis => {
            let inner = do_flagging(g.stream());
            let group = spanned_group(Delimiter::Parenthesis, inner, g.span());
            Some((TokenStream::from(group), start + 1))
        }
        // Identifier, path (`Other::key`), or call (`LOWER(k)`)
        TokenTree::Ident(_) => {
            let mut out = vec![first.clone()];
            let mut k = start + 1;
            while let (
                Some(TokenTree::Punct(c1)),
                Some(TokenTree::Punct(c2)),
                Some(ident @ TokenTree::Ident(_)),
            ) = (tokens.get(k), tokens.get(k + 1), tokens.get(k + 2))
                && c1.as_char() == ':'
                && c1.spacing() == Spacing::Joint
                && c2.as_char() == ':'
            {
                out.push(tokens[k].clone());
                out.push(tokens[k + 1].clone());
                out.push(ident.clone());
                k += 3;
            }
            if let Some(TokenTree::Group(g)) = tokens.get(k)
                && g.delimiter() == Delimiter::Parenthesis
            {
                let inner = do_flagging(g.stream());
                out.push(spanned_group(Delimiter::Parenthesis, inner, g.span()));
                k += 1;
            }
            Some((out.into_iter().collect(), k))
        }
        _ => None,
    }
}

fn do_flagging(input: TokenStream) -> TokenStream {
    let tokens: Vec<TokenTree> = input.into_iter().collect();
    let mut out = Vec::with_capacity(tokens.len());
    let mut i = 0;
    while i < tokens.len() {
        match &tokens[i] {
            // `#identifier`
            TokenTree::Punct(p)
                if p.as_char() == '#' && p.spacing() == Spacing::Alone && i + 1 < tokens.len() =>
            {
                let tt = &tokens[i + 1];
                let wrapped = quote_spanned!(p.span()=> ::tank::evaluated!(#tt));
                out.push(spanned_group(Delimiter::None, wrapped, p.span()));
                i += 2;
            }

            // JSON access `->` and `->>` rewritten to internal postfix method calls so syn handles precedence.
            TokenTree::Punct(p)
                if p.as_char() == '-'
                    && p.spacing() == Spacing::Joint
                    && !matches!(
                        i.checked_sub(1).and_then(|j| tokens.get(j)),
                        Some(TokenTree::Punct(prev)) if prev.as_char() == '|'
                    )
                    && matches!(
                        tokens.get(i + 1),
                        Some(TokenTree::Punct(gt)) if gt.as_char() == '>'
                    ) =>
            {
                let is_text = matches!(
                    (tokens.get(i + 1), tokens.get(i + 2)),
                    (Some(TokenTree::Punct(g1)), Some(TokenTree::Punct(g2)))
                        if g1.spacing() == Spacing::Joint && g2.as_char() == '>'
                );
                let rhs_start = if is_text { i + 3 } else { i + 2 };
                if let Some((rhs, next_i)) = parse_arrow_rhs(&tokens, rhs_start) {
                    let name = if is_text {
                        "__tank_json_text"
                    } else {
                        "__tank_json"
                    };
                    let mut dot = Punct::new('.', Spacing::Alone);
                    dot.set_span(p.span());
                    out.push(TokenTree::Punct(dot));
                    out.push(TokenTree::Ident(Ident::new(name, p.span())));
                    out.push(spanned_group(Delimiter::Parenthesis, rhs, p.span()));
                    i = next_i;
                } else {
                    out.push(tokens[i].clone());
                    i += 1;
                }
            }

            // Asterisk preceded by `.` or `,`, or alone as the entire stream
            TokenTree::Punct(p)
                if p.as_char() == '*'
                    && ((i == 0 && tokens.len() == 1)
                        || (i > 0
                            && matches!(
                                &tokens[i - 1],
                                TokenTree::Punct(a) if matches!(a.as_char(), '.' | ',')
                            ))) =>
            {
                out.push(spanned_group(
                    Delimiter::None,
                    quote_spanned!(p.span()=> ::tank::asterisk!()),
                    p.span(),
                ));
                i += 1;
            }

            // Question mark `?`
            TokenTree::Punct(p) if p.as_char() == '?' => {
                out.push(spanned_group(
                    Delimiter::None,
                    quote_spanned!(p.span()=> ::tank::question_mark!()),
                    p.span(),
                ));
                i += 1;
            }

            // Nested group
            TokenTree::Group(group) => {
                let content = do_flagging(group.stream());
                out.push(spanned_group(group.delimiter(), content, group.span()));
                i += 1;
            }

            // `NOT LIKE` / `NOT IN`
            TokenTree::Ident(cur)
                if i > 0
                    && cur == "NOT"
                    && matches!(
                        tokens.get(i + 1),
                        Some(TokenTree::Ident(next))
                            if matches!(next.to_string().as_str(), "LIKE" | "IN")
                    ) =>
            {
                i += 1;
            }

            tt => {
                out.push(tt.clone());
                i += 1;
            }
        }
    }
    out.into_iter().collect()
}

pub fn flag_evaluated(input: TokenStream) -> TokenStream {
    do_flagging(input)
}
