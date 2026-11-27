//! Which `input.*` calls a script declares, and the id each one's value is kept under. The compiler
//! builds the input schema (the Inputs tab, saved settings) from this list and the session answers
//! each call from it, so the two always agree on which calls are inputs.
//!
//! An input is a call in the value of a declaration, at any depth: `len = input.int(14)` and also
//! `pct = input.float(50) / 100` or `src = math.abs(input.float(1))`, as TradingView reads them.
//! Declarations at the top level and in its `if` blocks count. The first input call of a
//! declaration is kept under the declared name; a further one in the same declaration under the
//! name and its position (`range#2` for `range = input.int(1) + input.int(2)`).

use crate::pine::SourceRange;
use crate::pine::syntax::ast::{Argument, Expression, Statement};
use crate::pine::syntax::traversal::children;

/// One input call and the id its value is kept under.
pub struct DeclaredInput<'a> {
    pub id: String,
    /// `input.float`, `input.int`, … or `input`.
    pub function: &'a str,
    pub arguments: &'a [Argument],
    pub site: usize,
    pub range: SourceRange,
}

/// Whether `name` is an input function.
pub fn is_input(name: &str) -> bool {
    name == "input" || name.starts_with("input.")
}

/// Every input call of `statements`' declarations, in source order.
pub fn declared_inputs(statements: &[Statement]) -> Vec<DeclaredInput<'_>> {
    let mut out = Vec::new();
    collect(statements, &mut out);
    out
}

fn collect<'a>(statements: &'a [Statement], out: &mut Vec<DeclaredInput<'a>>) {
    for statement in statements {
        match statement {
            Statement::Declaration { name, value, .. } => {
                let mut calls = Vec::new();
                calls_in(value, &mut calls);
                for (position, (function, arguments, site, range)) in calls.into_iter().enumerate()
                {
                    out.push(DeclaredInput {
                        id: if position == 0 {
                            name.clone()
                        } else {
                            format!("{name}#{}", position + 1)
                        },
                        function,
                        arguments,
                        site,
                        range,
                    });
                }
            }
            Statement::Conditional {
                when_true,
                when_false,
                ..
            } => {
                collect(when_true, out);
                collect(when_false, out);
            }
            _ => {}
        }
    }
}

type Call<'a> = (&'a str, &'a [Argument], usize, SourceRange);

/// The input calls in `expression`, outermost and leftmost first. An input's own arguments are
/// constants, so nothing inside one is looked at.
fn calls_in<'a>(expression: &'a Expression, out: &mut Vec<Call<'a>>) {
    if let Expression::Call {
        name,
        arguments,
        site,
        range,
        ..
    } = expression
        && is_input(name)
    {
        out.push((name, arguments, *site, *range));
        return;
    }
    for child in children(expression) {
        calls_in(child, out);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pine::Limits;
    use crate::pine::compiler::{self, NoLibraries};

    fn ids(source: &str) -> Vec<(String, String)> {
        let program = compiler::compile(source, Limits::default(), &NoLibraries);
        declared_inputs(&program.statements)
            .into_iter()
            .map(|input| (input.id, input.function.to_owned()))
            .collect()
    }

    #[test]
    fn an_input_anywhere_in_a_declaration_is_an_input_of_that_name() {
        let source = "//@version=6
indicator(\"t\")
int len = input.int(14, \"Length\")
float pct = input.float(50, \"Percent\", 0, 100) / 100
float size = math.abs(input.float(1, \"Size\"))
int both = input.int(1, \"A\") + input.int(2, \"B\")
if barstate.isfirst
    float inner = input.float(3, \"Inner\") * 2
float plain = ta.sma(close, 3)
";
        assert_eq!(
            ids(source),
            [
                ("len".to_owned(), "input.int".to_owned()),
                ("pct".to_owned(), "input.float".to_owned()),
                ("size".to_owned(), "input.float".to_owned()),
                ("both".to_owned(), "input.int".to_owned()),
                ("both#2".to_owned(), "input.int".to_owned()),
                ("inner".to_owned(), "input.float".to_owned()),
            ]
        );
    }
}
