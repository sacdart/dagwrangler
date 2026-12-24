//! Safe controlled expression parser, validator, AST serializer, and Arrow evaluator.

use std::collections::BTreeSet;
use std::sync::Arc;

use arrow_array::builder::{
    BooleanBuilder, Date32Builder, Float64Builder, Int64Builder, StringBuilder,
    TimestampMicrosecondBuilder,
};
use arrow_array::{ArrayRef, RecordBatch};
use regex::Regex;
use serde::{Deserialize, Serialize};

use crate::error::CoreError;
use crate::key::{extract_key_value, KeyValue};
use crate::temporal::{
    date_diff_values, date_part_from_micros, date_trunc_days, format_date_days, format_date_with,
    format_timestamp_micros, format_timestamp_with, parse_date_str, parse_timestamp_str,
    MICROS_PER_DAY,
};

/// AST node representing a safe, allowlisted data-wrangling expression.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Expr {
    Column {
        name: String,
    },
    LiteralNull,
    LiteralBool {
        value: bool,
    },
    LiteralInt {
        value: i64,
    },
    LiteralFloat {
        value: f64,
    },
    LiteralStr {
        value: String,
    },
    Unary {
        op: String,
        expr: Box<Expr>,
    },
    Binary {
        op: String,
        left: Box<Expr>,
        right: Box<Expr>,
    },
    Call {
        name: String,
        args: Vec<Expr>,
    },
}

/// Structured result of validating an expression string against available column names.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct ExprValidation {
    pub valid: bool,
    pub referenced_columns: Vec<String>,
    pub ast_json: String,
    pub error: Option<String>,
}

#[derive(Debug, Clone, PartialEq)]
enum Token {
    Ident(String),
    Int(i64),
    Float(f64),
    Str(String),
    Plus,
    Minus,
    Star,
    Slash,
    EqEq,
    NotEq,
    Gt,
    GtEq,
    Lt,
    LtEq,
    LParen,
    RParen,
    Comma,
    Eof,
}

fn tokenize(input: &str) -> Result<Vec<Token>, CoreError> {
    let chars: Vec<char> = input.chars().collect();
    let mut i = 0;
    let mut tokens = Vec::new();

    while i < chars.len() {
        let ch = chars[i];
        if ch.is_whitespace() {
            i += 1;
            continue;
        }

        // Raw string literal: r"..." or r'...'
        if (ch == 'r' || ch == 'R')
            && i + 1 < chars.len()
            && (chars[i + 1] == '"' || chars[i + 1] == '\'')
        {
            let quote = chars[i + 1];
            i += 2;
            let start = i;
            while i < chars.len() && chars[i] != quote {
                i += 1;
            }
            if i >= chars.len() {
                return Err(CoreError::InvalidArgument(
                    "unterminated raw string literal".to_string(),
                ));
            }
            let s: String = chars[start..i].iter().collect();
            i += 1;
            tokens.push(Token::Str(s));
            continue;
        }

        // Quoted string literal
        if ch == '"' || ch == '\'' {
            let quote = ch;
            i += 1;
            let mut buf = String::new();
            let mut closed = false;
            while i < chars.len() {
                let c = chars[i];
                if c == '\\' && i + 1 < chars.len() {
                    let next = chars[i + 1];
                    match next {
                        '\\' => buf.push('\\'),
                        '"' => buf.push('"'),
                        '\'' => buf.push('\''),
                        'n' => buf.push('\n'),
                        't' => buf.push('\t'),
                        'r' => buf.push('\r'),
                        other => {
                            buf.push('\\');
                            buf.push(other);
                        }
                    }
                    i += 2;
                    continue;
                }
                if c == quote {
                    i += 1;
                    closed = true;
                    break;
                }
                buf.push(c);
                i += 1;
            }
            if !closed {
                return Err(CoreError::InvalidArgument(
                    "unterminated string literal".to_string(),
                ));
            }
            tokens.push(Token::Str(buf));
            continue;
        }

        // Backtick-quoted column identifier
        if ch == '`' {
            i += 1;
            let start = i;
            while i < chars.len() && chars[i] != '`' {
                i += 1;
            }
            if i >= chars.len() {
                return Err(CoreError::InvalidArgument(
                    "unterminated backtick identifier".to_string(),
                ));
            }
            let name: String = chars[start..i].iter().collect();
            if name.is_empty() {
                return Err(CoreError::InvalidArgument(
                    "empty backtick identifier".to_string(),
                ));
            }
            i += 1;
            tokens.push(Token::Ident(name));
            continue;
        }

        // Numbers
        if ch.is_ascii_digit() {
            let start = i;
            let mut has_dot = false;
            while i < chars.len() && (chars[i].is_ascii_digit() || (!has_dot && chars[i] == '.')) {
                if chars[i] == '.' {
                    if i + 1 < chars.len() && chars[i + 1].is_ascii_digit() {
                        has_dot = true;
                    } else {
                        break;
                    }
                }
                i += 1;
            }
            let text: String = chars[start..i].iter().collect();
            if has_dot {
                let val = text.parse::<f64>().map_err(|_| {
                    CoreError::InvalidArgument(format!("invalid float literal: {text}"))
                })?;
                tokens.push(Token::Float(val));
            } else {
                let val = text.parse::<i64>().map_err(|_| {
                    CoreError::InvalidArgument(format!("invalid integer literal: {text}"))
                })?;
                tokens.push(Token::Int(val));
            }
            continue;
        }

        // Identifiers and keywords
        if ch.is_ascii_alphabetic() || ch == '_' {
            let start = i;
            while i < chars.len() && (chars[i].is_ascii_alphanumeric() || chars[i] == '_') {
                i += 1;
            }
            let ident: String = chars[start..i].iter().collect();
            tokens.push(Token::Ident(ident));
            continue;
        }

        // Two-character operators
        if i + 1 < chars.len() {
            let pair = (ch, chars[i + 1]);
            match pair {
                ('=', '=') => {
                    tokens.push(Token::EqEq);
                    i += 2;
                    continue;
                }
                ('!', '=') => {
                    tokens.push(Token::NotEq);
                    i += 2;
                    continue;
                }
                ('>', '=') => {
                    tokens.push(Token::GtEq);
                    i += 2;
                    continue;
                }
                ('<', '=') => {
                    tokens.push(Token::LtEq);
                    i += 2;
                    continue;
                }
                _ => {}
            }
        }

        match ch {
            '+' => tokens.push(Token::Plus),
            '-' => tokens.push(Token::Minus),
            '*' => tokens.push(Token::Star),
            '/' => tokens.push(Token::Slash),
            '>' => tokens.push(Token::Gt),
            '<' => tokens.push(Token::Lt),
            '(' => tokens.push(Token::LParen),
            ')' => tokens.push(Token::RParen),
            ',' => tokens.push(Token::Comma),
            other => {
                return Err(CoreError::InvalidArgument(format!(
                    "unexpected character '{other}' in expression"
                )))
            }
        }
        i += 1;
    }

    tokens.push(Token::Eof);
    Ok(tokens)
}

struct Parser {
    tokens: Vec<Token>,
    pos: usize,
}

impl Parser {
    fn peek(&self) -> &Token {
        &self.tokens[self.pos]
    }

    fn advance(&mut self) -> Token {
        let tok = self.tokens[self.pos].clone();
        if self.pos + 1 < self.tokens.len() {
            self.pos += 1;
        }
        tok
    }

    fn is_keyword(&self, kw: &str) -> bool {
        matches!(self.peek(), Token::Ident(s) if s.eq_ignore_ascii_case(kw))
    }

    fn parse_or(&mut self) -> Result<Expr, CoreError> {
        let mut left = self.parse_and()?;
        while self.is_keyword("or") {
            self.advance();
            let right = self.parse_and()?;
            left = Expr::Binary {
                op: "or".to_string(),
                left: Box::new(left),
                right: Box::new(right),
            };
        }
        Ok(left)
    }

    fn parse_and(&mut self) -> Result<Expr, CoreError> {
        let mut left = self.parse_cmp()?;
        while self.is_keyword("and") {
            self.advance();
            let right = self.parse_cmp()?;
            left = Expr::Binary {
                op: "and".to_string(),
                left: Box::new(left),
                right: Box::new(right),
            };
        }
        Ok(left)
    }

    fn parse_cmp(&mut self) -> Result<Expr, CoreError> {
        let mut left = self.parse_add()?;
        loop {
            let op = match self.peek() {
                Token::EqEq => "==",
                Token::NotEq => "!=",
                Token::Gt => ">",
                Token::GtEq => ">=",
                Token::Lt => "<",
                Token::LtEq => "<=",
                _ => break,
            };
            self.advance();
            let right = self.parse_add()?;
            left = Expr::Binary {
                op: op.to_string(),
                left: Box::new(left),
                right: Box::new(right),
            };
        }
        Ok(left)
    }

    fn parse_add(&mut self) -> Result<Expr, CoreError> {
        let mut left = self.parse_mul()?;
        loop {
            let op = match self.peek() {
                Token::Plus => "+",
                Token::Minus => "-",
                _ => break,
            };
            self.advance();
            let right = self.parse_mul()?;
            left = Expr::Binary {
                op: op.to_string(),
                left: Box::new(left),
                right: Box::new(right),
            };
        }
        Ok(left)
    }

    fn parse_mul(&mut self) -> Result<Expr, CoreError> {
        let mut left = self.parse_unary()?;
        loop {
            let op = match self.peek() {
                Token::Star => "*",
                Token::Slash => "/",
                _ => break,
            };
            self.advance();
            let right = self.parse_unary()?;
            left = Expr::Binary {
                op: op.to_string(),
                left: Box::new(left),
                right: Box::new(right),
            };
        }
        Ok(left)
    }

    fn parse_unary(&mut self) -> Result<Expr, CoreError> {
        if matches!(self.peek(), Token::Minus) {
            self.advance();
            let inner = self.parse_unary()?;
            return Ok(Expr::Unary {
                op: "-".to_string(),
                expr: Box::new(inner),
            });
        }
        if self.is_keyword("not") {
            self.advance();
            let inner = self.parse_unary()?;
            return Ok(Expr::Unary {
                op: "not".to_string(),
                expr: Box::new(inner),
            });
        }
        self.parse_primary()
    }

    fn parse_primary(&mut self) -> Result<Expr, CoreError> {
        match self.advance() {
            Token::Int(value) => Ok(Expr::LiteralInt { value }),
            Token::Float(value) => Ok(Expr::LiteralFloat { value }),
            Token::Str(value) => Ok(Expr::LiteralStr { value }),
            Token::LParen => {
                let inner = self.parse_or()?;
                if !matches!(self.advance(), Token::RParen) {
                    return Err(CoreError::InvalidArgument("expected closing ')'".into()));
                }
                Ok(inner)
            }
            Token::Ident(name) => {
                if matches!(self.peek(), Token::LParen) {
                    self.advance();
                    let mut args = Vec::new();
                    if !matches!(self.peek(), Token::RParen) {
                        loop {
                            args.push(self.parse_or()?);
                            if matches!(self.peek(), Token::Comma) {
                                self.advance();
                            } else {
                                break;
                            }
                        }
                    }
                    if !matches!(self.advance(), Token::RParen) {
                        return Err(CoreError::InvalidArgument(format!(
                            "expected closing ')' after arguments to '{name}'"
                        )));
                    }
                    let lowered = name.to_ascii_lowercase();
                    validate_call(&lowered, &args)?;
                    return Ok(Expr::Call {
                        name: lowered,
                        args,
                    });
                }
                match name.to_ascii_lowercase().as_str() {
                    "true" => Ok(Expr::LiteralBool { value: true }),
                    "false" => Ok(Expr::LiteralBool { value: false }),
                    "null" | "none" => Ok(Expr::LiteralNull),
                    _ => Ok(Expr::Column { name }),
                }
            }
            other => Err(CoreError::InvalidArgument(format!(
                "unexpected token {other:?} in expression"
            ))),
        }
    }
}

fn validate_call(name: &str, args: &[Expr]) -> Result<(), CoreError> {
    let arity = args.len();
    match name {
        "coalesce" | "concat" => {
            if arity < 2 {
                return Err(CoreError::InvalidArgument(format!(
                    "function '{name}' requires at least 2 arguments"
                )));
            }
        }
        "if" => {
            if arity != 3 {
                return Err(CoreError::InvalidArgument(
                    "function 'if' requires exactly 3 arguments".into(),
                ));
            }
        }
        "abs" | "floor" | "ceil" | "lower" | "upper" | "trim" | "length" | "is_null"
        | "not_null" | "cast_float" | "cast_int" | "cast_str" => {
            if arity != 1 {
                return Err(CoreError::InvalidArgument(format!(
                    "function '{name}' requires exactly 1 argument"
                )));
            }
        }
        "round" => {
            if !(1..=2).contains(&arity) {
                return Err(CoreError::InvalidArgument(
                    "function 'round' accepts 1 or 2 arguments".into(),
                ));
            }
        }
        "regex_extract" => {
            if !(2..=3).contains(&arity) {
                return Err(CoreError::InvalidArgument(
                    "function 'regex_extract' accepts 2 or 3 arguments".into(),
                ));
            }
            if let Expr::LiteralStr { value } = &args[1] {
                Regex::new(value).map_err(|err| {
                    CoreError::InvalidArgument(format!("invalid regex pattern '{value}': {err}"))
                })?;
            }
        }
        "regex_replace" => {
            if arity != 3 {
                return Err(CoreError::InvalidArgument(
                    "function 'regex_replace' requires exactly 3 arguments".into(),
                ));
            }
            if let Expr::LiteralStr { value } = &args[1] {
                Regex::new(value).map_err(|err| {
                    CoreError::InvalidArgument(format!("invalid regex pattern '{value}': {err}"))
                })?;
            }
        }
        "parse_date" => {
            if !(1..=2).contains(&arity) {
                return Err(CoreError::InvalidArgument(
                    "function 'parse_date' accepts 1 or 2 arguments".into(),
                ));
            }
        }
        "date_trunc" => {
            if arity != 2 {
                return Err(CoreError::InvalidArgument(
                    "function 'date_trunc' requires exactly 2 arguments".into(),
                ));
            }
            if let Expr::LiteralStr { value } = &args[1] {
                if !matches!(
                    value.to_ascii_lowercase().as_str(),
                    "day" | "week" | "month" | "quarter" | "year"
                ) {
                    return Err(CoreError::InvalidArgument(format!(
                        "unsupported date_trunc unit '{value}'; expected day, week, month, quarter, or year"
                    )));
                }
            } else {
                return Err(CoreError::InvalidArgument(
                    "function 'date_trunc' unit argument must be a string literal".into(),
                ));
            }
        }
        "date_part" => {
            if arity != 2 {
                return Err(CoreError::InvalidArgument(
                    "function 'date_part' requires exactly 2 arguments".into(),
                ));
            }
            if let Expr::LiteralStr { value } = &args[1] {
                if !matches!(
                    value.to_ascii_lowercase().as_str(),
                    "year" | "quarter" | "month" | "day" | "hour" | "minute" | "second"
                ) {
                    return Err(CoreError::InvalidArgument(format!(
                        "unsupported date_part '{value}'; expected year, quarter, month, day, hour, minute, or second"
                    )));
                }
            } else {
                return Err(CoreError::InvalidArgument(
                    "function 'date_part' part argument must be a string literal".into(),
                ));
            }
        }
        "date_diff" => {
            if arity != 3 {
                return Err(CoreError::InvalidArgument(
                    "function 'date_diff' requires exactly 3 arguments (end, start, unit)".into(),
                ));
            }
            if let Expr::LiteralStr { value } = &args[2] {
                if !matches!(
                    value.to_ascii_lowercase().as_str(),
                    "day" | "hour" | "minute" | "second"
                ) {
                    return Err(CoreError::InvalidArgument(format!(
                        "unsupported date_diff unit '{value}'; expected day, hour, minute, or second"
                    )));
                }
            } else {
                return Err(CoreError::InvalidArgument(
                    "function 'date_diff' unit argument must be a string literal".into(),
                ));
            }
        }
        "format_date" => {
            if arity != 2 {
                return Err(CoreError::InvalidArgument(
                    "function 'format_date' requires exactly 2 arguments".into(),
                ));
            }
        }
        other => {
            return Err(CoreError::InvalidArgument(format!(
                "unsupported function '{other}' in controlled expression"
            )))
        }
    }
    Ok(())
}

/// Parses and validates a controlled expression string into an [`Expr`] AST.
pub fn parse_expression(input: &str) -> Result<Expr, CoreError> {
    if input.trim().is_empty() {
        return Err(CoreError::InvalidArgument(
            "expression cannot be empty".into(),
        ));
    }
    let tokens = tokenize(input)?;
    let mut parser = Parser { tokens, pos: 0 };
    let expr = parser.parse_or()?;
    if !matches!(parser.peek(), Token::Eof) {
        return Err(CoreError::InvalidArgument(format!(
            "unexpected trailing token {:?} in expression",
            parser.peek()
        )));
    }
    Ok(expr)
}

/// Collects deduplicated, sorted column names referenced by `expr`.
pub fn referenced_columns(expr: &Expr) -> Vec<String> {
    let mut out = BTreeSet::new();
    collect_cols(expr, &mut out);
    out.into_iter().collect()
}

fn collect_cols(expr: &Expr, out: &mut BTreeSet<String>) {
    match expr {
        Expr::Column { name } => {
            out.insert(name.clone());
        }
        Expr::Unary { expr, .. } => collect_cols(expr, out),
        Expr::Binary { left, right, .. } => {
            collect_cols(left, out);
            collect_cols(right, out);
        }
        Expr::Call { args, .. } => {
            for arg in args {
                collect_cols(arg, out);
            }
        }
        Expr::LiteralNull
        | Expr::LiteralBool { .. }
        | Expr::LiteralInt { .. }
        | Expr::LiteralFloat { .. }
        | Expr::LiteralStr { .. } => {}
    }
}

/// Validates an expression string against `available_columns` and returns JSON AST metadata.
pub fn validate_expression(input: &str, available_columns: &[String]) -> ExprValidation {
    let expr = match parse_expression(input) {
        Ok(e) => e,
        Err(err) => {
            return ExprValidation {
                valid: false,
                referenced_columns: Vec::new(),
                ast_json: String::new(),
                error: Some(err.to_string()),
            }
        }
    };
    let cols = referenced_columns(&expr);
    let available: BTreeSet<&str> = available_columns.iter().map(String::as_str).collect();
    let missing: Vec<String> = cols
        .iter()
        .filter(|c| !available.contains(c.as_str()))
        .cloned()
        .collect();
    let ast_json = serde_json::to_string(&expr).unwrap_or_default();
    if !missing.is_empty() {
        return ExprValidation {
            valid: false,
            referenced_columns: cols,
            ast_json,
            error: Some(format!("unknown column(s): {}", missing.join(", "))),
        };
    }
    ExprValidation {
        valid: true,
        referenced_columns: cols,
        ast_json,
        error: None,
    }
}

#[derive(Debug, Clone)]
enum Val {
    Null,
    Bool(bool),
    Int(i64),
    Float(f64),
    Date(i32),
    Timestamp(i64),
    Str(String),
}

impl Val {
    fn from_key(k: KeyValue) -> Self {
        match k {
            KeyValue::Null => Self::Null,
            KeyValue::Bool(b) => Self::Bool(b),
            KeyValue::Int(i) => Self::Int(i as i64),
            KeyValue::Float(b) => Self::Float(f64::from_bits(b)),
            KeyValue::Date(d) => Self::Date(d),
            KeyValue::Timestamp(us) => Self::Timestamp(us),
            KeyValue::Str(s) => Self::Str(s),
        }
    }

    fn as_f64(&self) -> Option<f64> {
        match self {
            Self::Int(i) => Some(*i as f64),
            Self::Float(f) => Some(*f),
            Self::Bool(b) => Some(if *b { 1.0 } else { 0.0 }),
            Self::Str(s) => s.trim().parse::<f64>().ok().filter(|v| v.is_finite()),
            Self::Date(_) | Self::Timestamp(_) | Self::Null => None,
        }
    }

    fn as_bool(&self) -> Option<bool> {
        match self {
            Self::Bool(b) => Some(*b),
            _ => None,
        }
    }

    fn as_date_days(&self) -> Option<i32> {
        match self {
            Self::Date(d) => Some(*d),
            Self::Timestamp(us) => Some(us.div_euclid(MICROS_PER_DAY) as i32),
            Self::Str(s) => parse_date_str(s, None),
            _ => None,
        }
    }

    fn as_timestamp_micros(&self) -> Option<i64> {
        match self {
            Self::Timestamp(us) => Some(*us),
            Self::Date(d) => Some(i64::from(*d) * MICROS_PER_DAY),
            Self::Str(s) => parse_timestamp_str(s),
            _ => None,
        }
    }

    fn to_str_lossy(&self) -> Option<String> {
        match self {
            Self::Null => None,
            Self::Bool(b) => Some(b.to_string()),
            Self::Int(i) => Some(i.to_string()),
            Self::Float(f) => Some(f.to_string()),
            Self::Date(d) => Some(format_date_days(*d)),
            Self::Timestamp(us) => Some(format_timestamp_micros(*us)),
            Self::Str(s) => Some(s.clone()),
        }
    }
}

/// Evaluates a parsed [`Expr`] across all rows of `batch` into a typed Arrow array.
pub fn eval_expression(batch: &RecordBatch, expr: &Expr) -> Result<ArrayRef, CoreError> {
    let schema = batch.schema();
    for col in referenced_columns(expr) {
        if schema.index_of(&col).is_err() {
            return Err(CoreError::MissingColumn(col));
        }
    }

    let num_rows = batch.num_rows();
    let mut values = Vec::with_capacity(num_rows);
    for row in 0..num_rows {
        values.push(eval_row(batch, expr, row)?);
    }
    values_to_array(&values)
}

fn eval_row(batch: &RecordBatch, expr: &Expr, row: usize) -> Result<Val, CoreError> {
    match expr {
        Expr::Column { name } => {
            let idx = batch
                .schema()
                .index_of(name)
                .map_err(|_| CoreError::MissingColumn(name.clone()))?;
            let kv = extract_key_value(batch.column(idx).as_ref(), row)?;
            Ok(Val::from_key(kv))
        }
        Expr::LiteralNull => Ok(Val::Null),
        Expr::LiteralBool { value } => Ok(Val::Bool(*value)),
        Expr::LiteralInt { value } => Ok(Val::Int(*value)),
        Expr::LiteralFloat { value } => Ok(Val::Float(*value)),
        Expr::LiteralStr { value } => Ok(Val::Str(value.clone())),
        Expr::Unary { op, expr } => {
            let v = eval_row(batch, expr, row)?;
            match (op.as_str(), v) {
                (_, Val::Null) => Ok(Val::Null),
                ("-", Val::Int(i)) => Ok(Val::Int(-i)),
                ("-", Val::Float(f)) => Ok(Val::Float(-f)),
                ("not", Val::Bool(b)) => Ok(Val::Bool(!b)),
                (other, val) => Err(CoreError::InvalidArgument(format!(
                    "invalid unary op '{other}' on {val:?}"
                ))),
            }
        }
        Expr::Binary { op, left, right } => {
            let l = eval_row(batch, left, row)?;
            let r = eval_row(batch, right, row)?;
            eval_binary(op, l, r)
        }
        Expr::Call { name, args } => eval_call(batch, name, args, row),
    }
}

fn eval_binary(op: &str, left: Val, right: Val) -> Result<Val, CoreError> {
    if matches!(op, "and" | "or") {
        let lb = left.as_bool();
        let rb = right.as_bool();
        return match (op, lb, rb) {
            ("and", Some(false), _) | ("and", _, Some(false)) => Ok(Val::Bool(false)),
            ("and", Some(true), Some(true)) => Ok(Val::Bool(true)),
            ("or", Some(true), _) | ("or", _, Some(true)) => Ok(Val::Bool(true)),
            ("or", Some(false), Some(false)) => Ok(Val::Bool(false)),
            _ => Ok(Val::Null),
        };
    }

    if matches!(left, Val::Null) || matches!(right, Val::Null) {
        return Ok(Val::Null);
    }

    match op {
        "+" => match (left, right) {
            (Val::Int(a), Val::Int(b)) => Ok(Val::Int(a + b)),
            (a, b) => match (a.as_f64(), b.as_f64()) {
                (Some(x), Some(y)) => Ok(Val::Float(x + y)),
                _ => Ok(Val::Null),
            },
        },
        "-" => match (left, right) {
            (Val::Int(a), Val::Int(b)) => Ok(Val::Int(a - b)),
            (a, b) => match (a.as_f64(), b.as_f64()) {
                (Some(x), Some(y)) => Ok(Val::Float(x - y)),
                _ => Ok(Val::Null),
            },
        },
        "*" => match (left, right) {
            (Val::Int(a), Val::Int(b)) => Ok(Val::Int(a * b)),
            (a, b) => match (a.as_f64(), b.as_f64()) {
                (Some(x), Some(y)) => Ok(Val::Float(x * y)),
                _ => Ok(Val::Null),
            },
        },
        "/" => match (left.as_f64(), right.as_f64()) {
            (Some(_), Some(0.0)) => Ok(Val::Null),
            (Some(x), Some(y)) => Ok(Val::Float(x / y)),
            _ => Ok(Val::Null),
        },
        "==" | "!=" | ">" | ">=" | "<" | "<=" => {
            let ord = match (&left, &right) {
                (Val::Str(a), Val::Str(b)) => a.cmp(b),
                (Val::Bool(a), Val::Bool(b)) => a.cmp(b),
                (Val::Int(a), Val::Int(b)) => a.cmp(b),
                (Val::Date(a), Val::Date(b)) => a.cmp(b),
                (Val::Timestamp(a), Val::Timestamp(b)) => a.cmp(b),
                (Val::Date(d), Val::Timestamp(us)) => (i64::from(*d) * MICROS_PER_DAY).cmp(us),
                (Val::Timestamp(us), Val::Date(d)) => us.cmp(&(i64::from(*d) * MICROS_PER_DAY)),
                _ => match (left.as_f64(), right.as_f64()) {
                    (Some(a), Some(b)) => a.total_cmp(&b),
                    _ => return Ok(Val::Null),
                },
            };
            let matched = match op {
                "==" => ord.is_eq(),
                "!=" => ord.is_ne(),
                ">" => ord.is_gt(),
                ">=" => ord.is_ge(),
                "<" => ord.is_lt(),
                "<=" => ord.is_le(),
                _ => false,
            };
            Ok(Val::Bool(matched))
        }
        other => Err(CoreError::InvalidArgument(format!(
            "unsupported binary operator '{other}'"
        ))),
    }
}

fn eval_call(batch: &RecordBatch, name: &str, args: &[Expr], row: usize) -> Result<Val, CoreError> {
    match name {
        "coalesce" => {
            for arg in args {
                let v = eval_row(batch, arg, row)?;
                if !matches!(v, Val::Null) {
                    return Ok(v);
                }
            }
            Ok(Val::Null)
        }
        "if" => {
            let cond = eval_row(batch, &args[0], row)?;
            if matches!(cond, Val::Bool(true)) {
                eval_row(batch, &args[1], row)
            } else {
                eval_row(batch, &args[2], row)
            }
        }
        "is_null" => Ok(Val::Bool(matches!(
            eval_row(batch, &args[0], row)?,
            Val::Null
        ))),
        "not_null" => Ok(Val::Bool(!matches!(
            eval_row(batch, &args[0], row)?,
            Val::Null
        ))),
        "abs" => match eval_row(batch, &args[0], row)? {
            Val::Int(i) => Ok(Val::Int(i.abs())),
            Val::Float(f) => Ok(Val::Float(f.abs())),
            Val::Null => Ok(Val::Null),
            other => Err(CoreError::InvalidArgument(format!(
                "abs() requires numeric input, got {other:?}"
            ))),
        },
        "floor" => Ok(match eval_row(batch, &args[0], row)?.as_f64() {
            Some(f) => Val::Float(f.floor()),
            None => Val::Null,
        }),
        "ceil" => Ok(match eval_row(batch, &args[0], row)?.as_f64() {
            Some(f) => Val::Float(f.ceil()),
            None => Val::Null,
        }),
        "round" => {
            let Some(val) = eval_row(batch, &args[0], row)?.as_f64() else {
                return Ok(Val::Null);
            };
            let digits = if args.len() == 2 {
                eval_row(batch, &args[1], row)?.as_f64().unwrap_or(0.0) as i32
            } else {
                0
            };
            let factor = 10_f64.powi(digits);
            Ok(Val::Float((val * factor).round() / factor))
        }
        "lower" => Ok(match eval_row(batch, &args[0], row)?.to_str_lossy() {
            Some(s) => Val::Str(s.to_lowercase()),
            None => Val::Null,
        }),
        "upper" => Ok(match eval_row(batch, &args[0], row)?.to_str_lossy() {
            Some(s) => Val::Str(s.to_uppercase()),
            None => Val::Null,
        }),
        "trim" => Ok(match eval_row(batch, &args[0], row)?.to_str_lossy() {
            Some(s) => Val::Str(s.trim().to_string()),
            None => Val::Null,
        }),
        "length" => Ok(match eval_row(batch, &args[0], row)?.to_str_lossy() {
            Some(s) => Val::Int(s.chars().count() as i64),
            None => Val::Null,
        }),
        "concat" => {
            let mut out = String::new();
            for arg in args {
                let Some(s) = eval_row(batch, arg, row)?.to_str_lossy() else {
                    return Ok(Val::Null);
                };
                out.push_str(&s);
            }
            Ok(Val::Str(out))
        }
        "regex_extract" => {
            let Some(s) = eval_row(batch, &args[0], row)?.to_str_lossy() else {
                return Ok(Val::Null);
            };
            let Some(pat) = eval_row(batch, &args[1], row)?.to_str_lossy() else {
                return Ok(Val::Null);
            };
            let group = if args.len() == 3 {
                eval_row(batch, &args[2], row)?.as_f64().unwrap_or(1.0) as usize
            } else {
                1
            };
            let re = Regex::new(&pat)
                .map_err(|err| CoreError::InvalidArgument(format!("invalid regex: {err}")))?;
            Ok(match re.captures(&s).and_then(|c| c.get(group)) {
                Some(m) => Val::Str(m.as_str().to_string()),
                None => Val::Null,
            })
        }
        "regex_replace" => {
            let Some(s) = eval_row(batch, &args[0], row)?.to_str_lossy() else {
                return Ok(Val::Null);
            };
            let Some(pat) = eval_row(batch, &args[1], row)?.to_str_lossy() else {
                return Ok(Val::Null);
            };
            let Some(repl) = eval_row(batch, &args[2], row)?.to_str_lossy() else {
                return Ok(Val::Null);
            };
            let re = Regex::new(&pat)
                .map_err(|err| CoreError::InvalidArgument(format!("invalid regex: {err}")))?;
            Ok(Val::Str(re.replace_all(&s, repl.as_str()).into_owned()))
        }
        "cast_float" => Ok(match eval_row(batch, &args[0], row)?.as_f64() {
            Some(f) => Val::Float(f),
            None => Val::Null,
        }),
        "cast_int" => Ok(match eval_row(batch, &args[0], row)?.as_f64() {
            Some(f) if f.is_finite() => Val::Int(f.trunc() as i64),
            _ => Val::Null,
        }),
        "cast_str" => Ok(match eval_row(batch, &args[0], row)?.to_str_lossy() {
            Some(s) => Val::Str(s),
            None => Val::Null,
        }),
        "parse_date" => {
            let val = eval_row(batch, &args[0], row)?;
            let fmt = if args.len() == 2 {
                match eval_row(batch, &args[1], row)?.to_str_lossy() {
                    Some(s) => Some(s),
                    None => return Ok(Val::Null),
                }
            } else {
                None
            };
            let parsed = match val {
                Val::Null => None,
                Val::Date(d) => Some(d),
                Val::Timestamp(us) => Some(us.div_euclid(MICROS_PER_DAY) as i32),
                Val::Str(s) => parse_date_str(&s, fmt.as_deref()),
                _ => None,
            };
            Ok(parsed.map_or(Val::Null, Val::Date))
        }
        "date_trunc" => {
            let val = eval_row(batch, &args[0], row)?;
            let unit = eval_row(batch, &args[1], row)?
                .to_str_lossy()
                .unwrap_or_default()
                .to_ascii_lowercase();
            let Some(days) = val.as_date_days() else {
                return Ok(Val::Null);
            };
            Ok(Val::Date(date_trunc_days(days, &unit)?))
        }
        "date_part" => {
            let val = eval_row(batch, &args[0], row)?;
            let part = eval_row(batch, &args[1], row)?
                .to_str_lossy()
                .unwrap_or_default()
                .to_ascii_lowercase();
            let Some(us) = val.as_timestamp_micros() else {
                return Ok(Val::Null);
            };
            Ok(Val::Int(date_part_from_micros(us, &part)?))
        }
        "date_diff" => {
            let end_val = eval_row(batch, &args[0], row)?;
            let start_val = eval_row(batch, &args[1], row)?;
            let unit = eval_row(batch, &args[2], row)?
                .to_str_lossy()
                .unwrap_or_default()
                .to_ascii_lowercase();
            let (Some(end_us), Some(start_us), Some(end_d), Some(start_d)) = (
                end_val.as_timestamp_micros(),
                start_val.as_timestamp_micros(),
                end_val.as_date_days(),
                start_val.as_date_days(),
            ) else {
                return Ok(Val::Null);
            };
            Ok(Val::Int(date_diff_values(
                end_us, start_us, end_d, start_d, &unit,
            )?))
        }
        "format_date" => {
            let val = eval_row(batch, &args[0], row)?;
            let Some(fmt) = eval_row(batch, &args[1], row)?.to_str_lossy() else {
                return Ok(Val::Null);
            };
            let formatted = match val {
                Val::Null => None,
                Val::Date(d) => format_date_with(d, &fmt),
                Val::Timestamp(us) => format_timestamp_with(us, &fmt),
                Val::Str(s) => {
                    if let Some(us) = parse_timestamp_str(&s) {
                        format_timestamp_with(us, &fmt)
                    } else {
                        parse_date_str(&s, None).and_then(|d| format_date_with(d, &fmt))
                    }
                }
                _ => None,
            };
            Ok(formatted.map_or(Val::Null, Val::Str))
        }
        other => Err(CoreError::InvalidArgument(format!(
            "unsupported function '{other}'"
        ))),
    }
}

fn values_to_array(values: &[Val]) -> Result<ArrayRef, CoreError> {
    let has_str = values.iter().any(|v| matches!(v, Val::Str(_)));
    let has_ts = values.iter().any(|v| matches!(v, Val::Timestamp(_)));
    let has_date = values.iter().any(|v| matches!(v, Val::Date(_)));
    let has_float = values.iter().any(|v| matches!(v, Val::Float(_)));
    let has_int = values.iter().any(|v| matches!(v, Val::Int(_)));
    let has_bool = values.iter().any(|v| matches!(v, Val::Bool(_)));

    if has_str {
        let mut b = StringBuilder::with_capacity(values.len(), values.len() * 8);
        for v in values {
            match v.to_str_lossy() {
                Some(s) => b.append_value(s),
                None => b.append_null(),
            }
        }
        Ok(Arc::new(b.finish()))
    } else if has_ts {
        let mut b = TimestampMicrosecondBuilder::with_capacity(values.len());
        for v in values {
            match v.as_timestamp_micros() {
                Some(us) => b.append_value(us),
                None => b.append_null(),
            }
        }
        Ok(Arc::new(b.finish()))
    } else if has_date {
        let mut b = Date32Builder::with_capacity(values.len());
        for v in values {
            match v.as_date_days() {
                Some(d) => b.append_value(d),
                None => b.append_null(),
            }
        }
        Ok(Arc::new(b.finish()))
    } else if has_float {
        let mut b = Float64Builder::with_capacity(values.len());
        for v in values {
            match v.as_f64() {
                Some(f) => b.append_value(f),
                None => b.append_null(),
            }
        }
        Ok(Arc::new(b.finish()))
    } else if has_int {
        let mut b = Int64Builder::with_capacity(values.len());
        for v in values {
            match v {
                Val::Int(i) => b.append_value(*i),
                Val::Bool(flag) => b.append_value(i64::from(*flag)),
                _ => b.append_null(),
            }
        }
        Ok(Arc::new(b.finish()))
    } else if has_bool {
        let mut b = BooleanBuilder::with_capacity(values.len());
        for v in values {
            match v {
                Val::Bool(flag) => b.append_value(*flag),
                _ => b.append_null(),
            }
        }
        Ok(Arc::new(b.finish()))
    } else {
        let mut b = StringBuilder::with_capacity(values.len(), 0);
        for _ in values {
            b.append_null();
        }
        Ok(Arc::new(b.finish()))
    }
}
