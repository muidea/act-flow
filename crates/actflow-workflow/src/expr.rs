use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use globset::Glob;
use serde_json::{Map, Value};
use sha2::{Digest, Sha256};
use thiserror::Error;

/// Errors returned while lexing, parsing, or evaluating `${{ ... }}` expressions.
#[derive(Debug, Error)]
pub enum ExprError {
    #[error("expression syntax error: {0}")]
    Syntax(String),
    #[error("unknown function '{0}'")]
    UnknownFunction(String),
    #[error("invalid arguments for function '{func}': {reason}")]
    InvalidArgs { func: String, reason: String },
    #[error("I/O error during hashFiles: {0}")]
    Io(String),
}

/// Evaluation context carrying dynamic GitHub Actions scopes (`github`, `needs`, `strategy`,
/// `matrix`, `vars`, `inputs`, `env`, `steps`, `runner`, `secrets`, `job`) and status state.
#[derive(Clone, Debug)]
pub struct ExprContext {
    pub scopes: Map<String, Value>,
    pub job_failed: bool,
    pub job_cancelled: bool,
    pub job_skipped: bool,
    pub workspace_root: Option<PathBuf>,
}

impl Default for ExprContext {
    fn default() -> Self {
        Self {
            scopes: Map::new(),
            job_failed: false,
            job_cancelled: false,
            job_skipped: false,
            workspace_root: None,
        }
    }
}

impl ExprContext {
    pub fn set_scope(&mut self, name: impl Into<String>, value: Value) {
        self.scopes.insert(name.into(), value);
    }
}

/// Interpolate all `${{ ... }}` blocks inside a template string.
pub fn interpolate_template(template: &str, ctx: &ExprContext) -> Result<String, ExprError> {
    let mut out = String::with_capacity(template.len());
    let mut rest = template;
    while let Some(start) = rest.find("${{") {
        out.push_str(&rest[..start]);
        let after_open = &rest[start + 3..];
        let Some(end) = find_expr_end(after_open) else {
            return Err(ExprError::Syntax(
                "unterminated '${{' expression".to_string(),
            ));
        };
        let expr_str = after_open[..end].trim();
        let val = eval_expr(expr_str, ctx)?;
        out.push_str(&value_to_string(&val));
        rest = &after_open[end + 2..];
    }
    out.push_str(rest);
    Ok(out)
}

/// Evaluate a Job or Step `if:` expression with implicit `${{ ... }}` wrapping
/// and automatic `success() && (...)` guard when no status function is explicitly called.
pub fn eval_if_condition(if_expr: Option<&str>, ctx: &ExprContext) -> Result<bool, ExprError> {
    let Some(raw) = if_expr.map(str::trim).filter(|s| !s.is_empty()) else {
        return Ok(!ctx.job_failed && !ctx.job_cancelled && !ctx.job_skipped);
    };
    let inner = if let Some(stripped) = raw.strip_prefix("${{").and_then(|s| s.strip_suffix("}}")) {
        stripped.trim()
    } else {
        raw
    };
    let lower = inner.to_ascii_lowercase();
    let has_status_fn = lower.contains("success(")
        || lower.contains("failure(")
        || lower.contains("always(")
        || lower.contains("cancelled(");
    let effective = if has_status_fn {
        inner.to_string()
    } else {
        format!("success() && ({inner})")
    };
    let val = eval_expr(&effective, ctx)?;
    Ok(is_truthy(&val))
}

/// Parse and evaluate a standalone expression (without outer `${{ }}`).
pub fn eval_expr(input: &str, ctx: &ExprContext) -> Result<Value, ExprError> {
    let tokens = tokenize(input)?;
    let mut parser = Parser { tokens, pos: 0 };
    let ast = parser.parse_or()?;
    if parser.pos < parser.tokens.len() {
        return Err(ExprError::Syntax(format!(
            "unexpected trailing token {:?}",
            parser.tokens[parser.pos]
        )));
    }
    eval_ast(&ast, ctx)
}

fn find_expr_end(s: &str) -> Option<usize> {
    let bytes = s.as_bytes();
    let mut i = 0;
    let mut in_str = false;
    while i < bytes.len() {
        if in_str {
            if bytes[i] == b'\'' {
                if i + 1 < bytes.len() && bytes[i + 1] == b'\'' {
                    i += 2;
                    continue;
                }
                in_str = false;
            }
            i += 1;
            continue;
        }
        if bytes[i] == b'\'' {
            in_str = true;
            i += 1;
            continue;
        }
        if bytes[i] == b'}' && i + 1 < bytes.len() && bytes[i + 1] == b'}' {
            return Some(i);
        }
        i += 1;
    }
    None
}

#[derive(Clone, Debug, PartialEq)]
enum Token {
    Ident(String),
    String(String),
    Number(f64),
    Bool(bool),
    Null,
    LParen,
    RParen,
    LBracket,
    RBracket,
    Dot,
    Comma,
    Star,
    Bang,
    AndAnd,
    OrOr,
    EqEq,
    NotEq,
    Lt,
    Le,
    Gt,
    Ge,
}

fn tokenize(input: &str) -> Result<Vec<Token>, ExprError> {
    let chars: Vec<char> = input.chars().collect();
    let mut i = 0;
    let mut tokens = Vec::new();
    while i < chars.len() {
        let c = chars[i];
        if c.is_whitespace() {
            i += 1;
            continue;
        }
        match c {
            '(' => {
                tokens.push(Token::LParen);
                i += 1;
            }
            ')' => {
                tokens.push(Token::RParen);
                i += 1;
            }
            '[' => {
                tokens.push(Token::LBracket);
                i += 1;
            }
            ']' => {
                tokens.push(Token::RBracket);
                i += 1;
            }
            '.' => {
                tokens.push(Token::Dot);
                i += 1;
            }
            ',' => {
                tokens.push(Token::Comma);
                i += 1;
            }
            '*' => {
                tokens.push(Token::Star);
                i += 1;
            }
            '!' => {
                if i + 1 < chars.len() && chars[i + 1] == '=' {
                    tokens.push(Token::NotEq);
                    i += 2;
                } else {
                    tokens.push(Token::Bang);
                    i += 1;
                }
            }
            '=' if i + 1 < chars.len() && chars[i + 1] == '=' => {
                tokens.push(Token::EqEq);
                i += 2;
            }
            '&' if i + 1 < chars.len() && chars[i + 1] == '&' => {
                tokens.push(Token::AndAnd);
                i += 2;
            }
            '|' if i + 1 < chars.len() && chars[i + 1] == '|' => {
                tokens.push(Token::OrOr);
                i += 2;
            }
            '<' => {
                if i + 1 < chars.len() && chars[i + 1] == '=' {
                    tokens.push(Token::Le);
                    i += 2;
                } else {
                    tokens.push(Token::Lt);
                    i += 1;
                }
            }
            '>' => {
                if i + 1 < chars.len() && chars[i + 1] == '=' {
                    tokens.push(Token::Ge);
                    i += 2;
                } else {
                    tokens.push(Token::Gt);
                    i += 1;
                }
            }
            '\'' => {
                i += 1;
                let mut s = String::new();
                let mut closed = false;
                while i < chars.len() {
                    if chars[i] == '\'' {
                        if i + 1 < chars.len() && chars[i + 1] == '\'' {
                            s.push('\'');
                            i += 2;
                            continue;
                        }
                        closed = true;
                        i += 1;
                        break;
                    }
                    s.push(chars[i]);
                    i += 1;
                }
                if !closed {
                    return Err(ExprError::Syntax("unterminated string literal".to_string()));
                }
                tokens.push(Token::String(s));
            }
            d if d.is_ascii_digit()
                || (d == '-' && i + 1 < chars.len() && chars[i + 1].is_ascii_digit()) =>
            {
                let start = i;
                if d == '-' {
                    i += 1;
                }
                while i < chars.len() && (chars[i].is_ascii_digit() || chars[i] == '.') {
                    i += 1;
                }
                let raw: String = chars[start..i].iter().collect();
                let n: f64 = raw
                    .parse()
                    .map_err(|_| ExprError::Syntax(format!("invalid number '{raw}'")))?;
                tokens.push(Token::Number(n));
            }
            id if id.is_ascii_alphabetic() || id == '_' => {
                let start = i;
                while i < chars.len()
                    && (chars[i].is_ascii_alphanumeric() || chars[i] == '_' || chars[i] == '-')
                {
                    i += 1;
                }
                let word: String = chars[start..i].iter().collect();
                match word.as_str() {
                    "true" => tokens.push(Token::Bool(true)),
                    "false" => tokens.push(Token::Bool(false)),
                    "null" => tokens.push(Token::Null),
                    _ => tokens.push(Token::Ident(word)),
                }
            }
            other => {
                return Err(ExprError::Syntax(format!(
                    "unexpected character '{other}' in expression"
                )));
            }
        }
    }
    Ok(tokens)
}

#[derive(Debug)]
enum Ast {
    Literal(Value),
    Ident(String),
    Call(String, Vec<Ast>),
    Prop(Box<Ast>, String),
    Wildcard(Box<Ast>),
    Index(Box<Ast>, Box<Ast>),
    Not(Box<Ast>),
    Bin(BinOp, Box<Ast>, Box<Ast>),
}

#[derive(Clone, Copy, Debug)]
enum BinOp {
    Or,
    And,
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
}

struct Parser {
    tokens: Vec<Token>,
    pos: usize,
}

impl Parser {
    fn peek(&self) -> Option<&Token> {
        self.tokens.get(self.pos)
    }

    fn next(&mut self) -> Option<Token> {
        if self.pos < self.tokens.len() {
            let t = self.tokens[self.pos].clone();
            self.pos += 1;
            Some(t)
        } else {
            None
        }
    }

    fn parse_or(&mut self) -> Result<Ast, ExprError> {
        let mut lhs = self.parse_and()?;
        while self.peek() == Some(&Token::OrOr) {
            self.next();
            let rhs = self.parse_and()?;
            lhs = Ast::Bin(BinOp::Or, Box::new(lhs), Box::new(rhs));
        }
        Ok(lhs)
    }

    fn parse_and(&mut self) -> Result<Ast, ExprError> {
        let mut lhs = self.parse_eq()?;
        while self.peek() == Some(&Token::AndAnd) {
            self.next();
            let rhs = self.parse_eq()?;
            lhs = Ast::Bin(BinOp::And, Box::new(lhs), Box::new(rhs));
        }
        Ok(lhs)
    }

    fn parse_eq(&mut self) -> Result<Ast, ExprError> {
        let mut lhs = self.parse_cmp()?;
        loop {
            let op = match self.peek() {
                Some(Token::EqEq) => BinOp::Eq,
                Some(Token::NotEq) => BinOp::Ne,
                _ => break,
            };
            self.next();
            let rhs = self.parse_cmp()?;
            lhs = Ast::Bin(op, Box::new(lhs), Box::new(rhs));
        }
        Ok(lhs)
    }

    fn parse_cmp(&mut self) -> Result<Ast, ExprError> {
        let mut lhs = self.parse_unary()?;
        loop {
            let op = match self.peek() {
                Some(Token::Lt) => BinOp::Lt,
                Some(Token::Le) => BinOp::Le,
                Some(Token::Gt) => BinOp::Gt,
                Some(Token::Ge) => BinOp::Ge,
                _ => break,
            };
            self.next();
            let rhs = self.parse_unary()?;
            lhs = Ast::Bin(op, Box::new(lhs), Box::new(rhs));
        }
        Ok(lhs)
    }

    fn parse_unary(&mut self) -> Result<Ast, ExprError> {
        if self.peek() == Some(&Token::Bang) {
            self.next();
            return Ok(Ast::Not(Box::new(self.parse_unary()?)));
        }
        self.parse_postfix()
    }

    fn parse_postfix(&mut self) -> Result<Ast, ExprError> {
        let mut expr = self.parse_primary()?;
        loop {
            match self.peek() {
                Some(Token::Dot) => {
                    self.next();
                    match self.next() {
                        Some(Token::Ident(name)) => expr = Ast::Prop(Box::new(expr), name),
                        Some(Token::Star) => expr = Ast::Wildcard(Box::new(expr)),
                        other => {
                            return Err(ExprError::Syntax(format!(
                                "expected property name or '*' after '.', got {other:?}"
                            )));
                        }
                    }
                }
                Some(Token::LBracket) => {
                    self.next();
                    let idx = self.parse_or()?;
                    if self.next() != Some(Token::RBracket) {
                        return Err(ExprError::Syntax("expected ']'".to_string()));
                    }
                    expr = Ast::Index(Box::new(expr), Box::new(idx));
                }
                _ => break,
            }
        }
        Ok(expr)
    }

    fn parse_primary(&mut self) -> Result<Ast, ExprError> {
        match self.next() {
            Some(Token::Null) => Ok(Ast::Literal(Value::Null)),
            Some(Token::Bool(b)) => Ok(Ast::Literal(Value::Bool(b))),
            Some(Token::Number(n)) => {
                let num = serde_json::Number::from_f64(n)
                    .ok_or_else(|| ExprError::Syntax("non-finite number".to_string()))?;
                Ok(Ast::Literal(Value::Number(num)))
            }
            Some(Token::String(s)) => Ok(Ast::Literal(Value::String(s))),
            Some(Token::LParen) => {
                let inner = self.parse_or()?;
                if self.next() != Some(Token::RParen) {
                    return Err(ExprError::Syntax("expected ')'".to_string()));
                }
                Ok(inner)
            }
            Some(Token::Ident(name)) => {
                if self.peek() == Some(&Token::LParen) {
                    self.next();
                    let mut args = Vec::new();
                    if self.peek() != Some(&Token::RParen) {
                        loop {
                            args.push(self.parse_or()?);
                            if self.peek() == Some(&Token::Comma) {
                                self.next();
                            } else {
                                break;
                            }
                        }
                    }
                    if self.next() != Some(Token::RParen) {
                        return Err(ExprError::Syntax(
                            "expected ')' after arguments".to_string(),
                        ));
                    }
                    Ok(Ast::Call(name, args))
                } else {
                    Ok(Ast::Ident(name))
                }
            }
            other => Err(ExprError::Syntax(format!("unexpected token {other:?}"))),
        }
    }
}

fn eval_ast(ast: &Ast, ctx: &ExprContext) -> Result<Value, ExprError> {
    match ast {
        Ast::Literal(v) => Ok(v.clone()),
        Ast::Ident(name) => Ok(lookup_case_insensitive(&ctx.scopes, name).unwrap_or(Value::Null)),
        Ast::Prop(base, prop) => {
            let val = eval_ast(base, ctx)?;
            Ok(match val {
                Value::Object(map) => lookup_case_insensitive(&map, prop).unwrap_or(Value::Null),
                Value::Array(items) => {
                    // Support chained projection after `a.*`
                    let projected: Vec<Value> = items
                        .into_iter()
                        .filter_map(|item| match item {
                            Value::Object(map) => lookup_case_insensitive(&map, prop),
                            _ => None,
                        })
                        .collect();
                    Value::Array(projected)
                }
                _ => Value::Null,
            })
        }
        Ast::Wildcard(base) => {
            let val = eval_ast(base, ctx)?;
            Ok(match val {
                Value::Array(arr) => Value::Array(arr),
                Value::Object(map) => Value::Array(map.into_values().collect()),
                _ => Value::Array(Vec::new()),
            })
        }
        Ast::Index(base, idx) => {
            let base_v = eval_ast(base, ctx)?;
            let idx_v = eval_ast(idx, ctx)?;
            Ok(match (base_v, idx_v) {
                (Value::Object(map), Value::String(k)) => {
                    lookup_case_insensitive(&map, &k).unwrap_or(Value::Null)
                }
                (Value::Array(arr), Value::Number(n)) => n
                    .as_u64()
                    .and_then(|i| arr.get(i as usize))
                    .cloned()
                    .unwrap_or(Value::Null),
                _ => Value::Null,
            })
        }
        Ast::Not(inner) => Ok(Value::Bool(!is_truthy(&eval_ast(inner, ctx)?))),
        Ast::Bin(BinOp::Or, l, r) => {
            let lv = eval_ast(l, ctx)?;
            if is_truthy(&lv) {
                Ok(lv)
            } else {
                eval_ast(r, ctx)
            }
        }
        Ast::Bin(BinOp::And, l, r) => {
            let lv = eval_ast(l, ctx)?;
            if !is_truthy(&lv) {
                Ok(lv)
            } else {
                eval_ast(r, ctx)
            }
        }
        Ast::Bin(op, l, r) => {
            let lv = eval_ast(l, ctx)?;
            let rv = eval_ast(r, ctx)?;
            let res = match op {
                BinOp::Eq => loose_eq(&lv, &rv),
                BinOp::Ne => !loose_eq(&lv, &rv),
                BinOp::Lt => loose_cmp(&lv, &rv) < 0,
                BinOp::Le => loose_cmp(&lv, &rv) <= 0,
                BinOp::Gt => loose_cmp(&lv, &rv) > 0,
                BinOp::Ge => loose_cmp(&lv, &rv) >= 0,
                BinOp::And | BinOp::Or => unreachable!(),
            };
            Ok(Value::Bool(res))
        }
        Ast::Call(name, arg_asts) => {
            let mut args = Vec::with_capacity(arg_asts.len());
            for a in arg_asts {
                args.push(eval_ast(a, ctx)?);
            }
            eval_builtin(name, &args, ctx)
        }
    }
}

fn eval_builtin(name: &str, args: &[Value], ctx: &ExprContext) -> Result<Value, ExprError> {
    match name.to_ascii_lowercase().as_str() {
        "success" => Ok(Value::Bool(
            !ctx.job_failed && !ctx.job_cancelled && !ctx.job_skipped,
        )),
        "failure" => Ok(Value::Bool(ctx.job_failed)),
        "always" => Ok(Value::Bool(true)),
        "cancelled" => Ok(Value::Bool(ctx.job_cancelled)),
        "contains" => {
            if args.len() != 2 {
                return Err(ExprError::InvalidArgs {
                    func: name.to_string(),
                    reason: "expected 2 arguments".to_string(),
                });
            }
            match &args[0] {
                Value::Array(arr) => Ok(Value::Bool(arr.iter().any(|v| loose_eq(v, &args[1])))),
                _ => {
                    let hay = value_to_string(&args[0]).to_ascii_lowercase();
                    let needle = value_to_string(&args[1]).to_ascii_lowercase();
                    Ok(Value::Bool(hay.contains(&needle)))
                }
            }
        }
        "startswith" => {
            if args.len() != 2 {
                return Err(ExprError::InvalidArgs {
                    func: name.to_string(),
                    reason: "expected 2 arguments".to_string(),
                });
            }
            Ok(Value::Bool(
                value_to_string(&args[0])
                    .to_ascii_lowercase()
                    .starts_with(&value_to_string(&args[1]).to_ascii_lowercase()),
            ))
        }
        "endswith" => {
            if args.len() != 2 {
                return Err(ExprError::InvalidArgs {
                    func: name.to_string(),
                    reason: "expected 2 arguments".to_string(),
                });
            }
            Ok(Value::Bool(
                value_to_string(&args[0])
                    .to_ascii_lowercase()
                    .ends_with(&value_to_string(&args[1]).to_ascii_lowercase()),
            ))
        }
        "format" => {
            if args.is_empty() {
                return Err(ExprError::InvalidArgs {
                    func: name.to_string(),
                    reason: "expected format string".to_string(),
                });
            }
            let mut out = value_to_string(&args[0]);
            for (idx, val) in args.iter().skip(1).enumerate() {
                let placeholder = format!("{{{idx}}}");
                out = out.replace(&placeholder, &value_to_string(val));
            }
            Ok(Value::String(out))
        }
        "join" => {
            if args.is_empty() || args.len() > 2 {
                return Err(ExprError::InvalidArgs {
                    func: name.to_string(),
                    reason: "expected 1 or 2 arguments".to_string(),
                });
            }
            let sep = args
                .get(1)
                .map(value_to_string)
                .unwrap_or_else(|| ",".to_string());
            let joined = match &args[0] {
                Value::Array(arr) => arr
                    .iter()
                    .map(value_to_string)
                    .collect::<Vec<_>>()
                    .join(&sep),
                other => value_to_string(other),
            };
            Ok(Value::String(joined))
        }
        "tojson" => {
            if args.len() != 1 {
                return Err(ExprError::InvalidArgs {
                    func: name.to_string(),
                    reason: "expected 1 argument".to_string(),
                });
            }
            Ok(Value::String(
                serde_json::to_string_pretty(&args[0]).unwrap_or_else(|_| "null".to_string()),
            ))
        }
        "fromjson" => {
            if args.len() != 1 {
                return Err(ExprError::InvalidArgs {
                    func: name.to_string(),
                    reason: "expected 1 argument".to_string(),
                });
            }
            let raw = value_to_string(&args[0]);
            let parsed: Value = serde_json::from_str(&raw).map_err(|e| ExprError::InvalidArgs {
                func: name.to_string(),
                reason: e.to_string(),
            })?;
            Ok(parsed)
        }
        "hashfiles" => {
            let Some(root) = &ctx.workspace_root else {
                return Ok(Value::String(String::new()));
            };
            let patterns: Vec<String> = args.iter().map(value_to_string).collect();
            let digest = compute_hash_files(root, &patterns)?;
            Ok(Value::String(digest))
        }
        _ => Err(ExprError::UnknownFunction(name.to_string())),
    }
}

/// Compute GitHub Actions `hashFiles(patterns...)` double SHA-256 over sorted matching files.
pub fn compute_hash_files(workspace_root: &Path, patterns: &[String]) -> Result<String, ExprError> {
    let mut files = Vec::new();
    collect_files_recursive(workspace_root, workspace_root, &mut files)?;
    files.sort();

    let mut matched_paths = Vec::new();
    for rel in files {
        let mut included = false;
        for raw in patterns {
            let (neg, pat) = match raw.strip_prefix('!') {
                Some(r) => (true, r),
                None => (false, raw.as_str()),
            };
            let matcher = Glob::new(pat)
                .map_err(|e| ExprError::InvalidArgs {
                    func: "hashFiles".to_string(),
                    reason: e.to_string(),
                })?
                .compile_matcher();
            if matcher.is_match(&rel) {
                included = !neg;
            }
        }
        if included {
            matched_paths.push(rel);
        }
    }

    if matched_paths.is_empty() {
        return Ok(String::new());
    }

    let mut outer = Sha256::new();
    for rel in matched_paths {
        let full = workspace_root.join(&rel);
        let bytes = std::fs::read(&full).map_err(|e| ExprError::Io(e.to_string()))?;
        let file_hash = Sha256::digest(&bytes);
        outer.update(file_hash);
    }
    Ok(hex::encode(outer.finalize()))
}

fn collect_files_recursive(
    root: &Path,
    dir: &Path,
    out: &mut Vec<String>,
) -> Result<(), ExprError> {
    let entries = std::fs::read_dir(dir).map_err(|e| ExprError::Io(e.to_string()))?;
    for entry in entries {
        let entry = entry.map_err(|e| ExprError::Io(e.to_string()))?;
        let path = entry.path();
        if path.file_name().is_some_and(|n| n == ".git") {
            continue;
        }
        if path.is_dir() {
            collect_files_recursive(root, &path, out)?;
        } else if path.is_file()
            && let Ok(rel) = path.strip_prefix(root)
        {
            out.push(rel.to_string_lossy().replace('\\', "/"));
        }
    }
    Ok(())
}

fn lookup_case_insensitive(map: &Map<String, Value>, key: &str) -> Option<Value> {
    if let Some(v) = map.get(key) {
        return Some(v.clone());
    }
    let lower = key.to_ascii_lowercase();
    map.iter()
        .find(|(k, _)| k.to_ascii_lowercase() == lower)
        .map(|(_, v)| v.clone())
}

pub fn is_truthy(v: &Value) -> bool {
    match v {
        Value::Null => false,
        Value::Bool(b) => *b,
        Value::Number(n) => n.as_f64().is_some_and(|x| x != 0.0 && !x.is_nan()),
        Value::String(s) => !s.is_empty(),
        Value::Array(_) | Value::Object(_) => true,
    }
}

pub fn value_to_string(v: &Value) -> String {
    match v {
        Value::Null => String::new(),
        Value::Bool(b) => b.to_string(),
        Value::Number(n) => n.to_string(),
        Value::String(s) => s.clone(),
        Value::Array(_) | Value::Object(_) => serde_json::to_string(v).unwrap_or_default(),
    }
}

fn to_number(v: &Value) -> f64 {
    match v {
        Value::Null => 0.0,
        Value::Bool(b) => {
            if *b {
                1.0
            } else {
                0.0
            }
        }
        Value::Number(n) => n.as_f64().unwrap_or(f64::NAN),
        Value::String(s) => {
            let trimmed = s.trim();
            if trimmed.is_empty() {
                0.0
            } else {
                trimmed.parse::<f64>().unwrap_or(f64::NAN)
            }
        }
        Value::Array(_) | Value::Object(_) => f64::NAN,
    }
}

fn loose_eq(a: &Value, b: &Value) -> bool {
    match (a, b) {
        (Value::Null, Value::Null) => true,
        (Value::String(sa), Value::String(sb)) => sa.eq_ignore_ascii_case(sb),
        (Value::Bool(ba), Value::Bool(bb)) => ba == bb,
        (Value::Number(_), _) | (_, Value::Number(_)) => {
            let na = to_number(a);
            let nb = to_number(b);
            !na.is_nan() && !nb.is_nan() && na == nb
        }
        (Value::Bool(_), _) | (_, Value::Bool(_)) => to_number(a) == to_number(b),
        _ => a == b,
    }
}

fn loose_cmp(a: &Value, b: &Value) -> i32 {
    match (a, b) {
        (Value::String(sa), Value::String(sb)) => {
            sa.to_ascii_lowercase().cmp(&sb.to_ascii_lowercase()) as i32
        }
        _ => {
            let na = to_number(a);
            let nb = to_number(b);
            if na < nb {
                -1
            } else if na > nb {
                1
            } else {
                0
            }
        }
    }
}

/// Helper to build a `serde_json::Value` object from a string map.
pub fn map_to_json(map: &BTreeMap<String, String>) -> Value {
    Value::Object(
        map.iter()
            .map(|(k, v)| (k.clone(), Value::String(v.clone())))
            .collect(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn evaluates_expressions_and_builtins() {
        let mut ctx = ExprContext::default();
        ctx.set_scope(
            "github",
            json!({ "ref": "refs/heads/main", "event_name": "push" }),
        );
        ctx.set_scope("matrix", json!({ "os": "ubuntu-latest" }));
        ctx.set_scope("items", json!([{ "id": 1 }, { "id": 2 }]));

        let rendered = interpolate_template(
            "ci-${{ matrix.os }}-${{ startsWith(github.ref, 'refs/heads/') }}",
            &ctx,
        )
        .unwrap();
        assert_eq!(rendered, "ci-ubuntu-latest-true");

        let projected = eval_expr("join(items.*.id, '-')", &ctx).unwrap();
        assert_eq!(projected, json!("1-2"));

        assert!(eval_if_condition(Some("github.event_name == 'PUSH'"), &ctx).unwrap());
        ctx.job_failed = true;
        assert!(!eval_if_condition(Some("github.event_name == 'push'"), &ctx).unwrap());
        assert!(eval_if_condition(Some("failure() || always()"), &ctx).unwrap());
    }

    #[test]
    fn computes_deterministic_hash_files() {
        let dir = std::env::temp_dir().join(format!("actflow-hashfiles-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("Cargo.lock"), b"lock-content").unwrap();

        let mut ctx = ExprContext {
            workspace_root: Some(dir.clone()),
            ..Default::default()
        };
        ctx.set_scope("github", json!({}));
        let h1 = eval_expr("hashFiles('**/Cargo.lock')", &ctx).unwrap();
        let h2 = eval_expr("hashFiles('**/Cargo.lock')", &ctx).unwrap();
        assert_eq!(h1, h2);
        assert_eq!(h1.as_str().unwrap().len(), 64);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn eval_if_condition_treats_skipped_need_as_not_success_and_not_failure() {
        let mut ctx = ExprContext {
            job_skipped: true,
            ..Default::default()
        };
        ctx.set_scope(
            "needs",
            json!({
                "plan": { "result": "success", "outputs": { "package_bundle": "true" } },
                "upstream": { "result": "skipped", "outputs": {} }
            }),
        );

        assert!(!eval_if_condition(None, &ctx).unwrap());
        assert!(
            !eval_if_condition(Some("needs.plan.outputs.package_bundle == 'true'"), &ctx).unwrap()
        );
        assert!(!eval_if_condition(Some("success()"), &ctx).unwrap());
        assert!(!eval_if_condition(Some("failure()"), &ctx).unwrap());
        assert!(!eval_if_condition(Some("cancelled()"), &ctx).unwrap());
        assert!(
            eval_if_condition(
                Some("always() && needs.plan.outputs.package_bundle == 'true'"),
                &ctx
            )
            .unwrap()
        );
        assert!(
            eval_if_condition(
                Some("!cancelled() && needs.upstream.result == 'skipped'"),
                &ctx
            )
            .unwrap()
        );
    }
}
