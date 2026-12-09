//! POSIX shell quoting and template formatting for Python codemode.

use monty_types::{CallArgs, ExcType, MontyException, ObjectRef};
use std::collections::{HashMap, HashSet};

fn py_exc(ty: ExcType, msg: impl Into<String>) -> MontyException {
    MontyException::new(ty, Some(msg.into()))
}

pub(super) fn single_pos_arg<'a>(
    args: &'a CallArgs,
    name: &str,
) -> Result<ObjectRef<'a>, MontyException> {
    if args.kwargs().len() != 0 || args.args().len() != 1 {
        return Err(py_exc(
            ExcType::TypeError,
            format!("{name}() takes exactly one positional argument."),
        ));
    }
    Ok(args.arg(0).expect("checked len == 1"))
}

pub(super) fn sh_quote_str(s: &str) -> Result<String, MontyException> {
    if s.contains('\0') {
        return Err(py_exc(
            ExcType::ValueError,
            "sh.quote string must not contain NUL (U+0000).",
        ));
    }
    Ok(format!("'{}'", s.replace('\'', "'\\''")))
}

pub(super) fn sh_quote_scalar(obj: ObjectRef<'_>) -> Result<String, MontyException> {
    match obj.type_name() {
        "str" => sh_quote_str(obj.as_str().unwrap_or("")),
        "int" => sh_quote_str(&obj.to_string()),
        "float" if obj.as_float().is_some_and(f64::is_finite) => sh_quote_str(&obj.to_string()),
        _ => Err(py_exc(
            ExcType::TypeError,
            "sh.quote requires a str or finite int/float.",
        )),
    }
}

pub(super) fn sh_join_sequence(
    obj: ObjectRef<'_>,
    str_only: bool,
) -> Result<String, MontyException> {
    if !matches!(obj.type_name(), "list" | "tuple") {
        let msg = if str_only {
            "shlex.join requires a list or tuple of strings."
        } else {
            "sh.join requires a list or tuple."
        };
        return Err(py_exc(ExcType::TypeError, msg));
    }
    let items = obj.items().unwrap_or_default();
    let mut parts = Vec::with_capacity(items.len());
    for item in items {
        let quoted = if str_only {
            if item.type_name() != "str" {
                return Err(py_exc(
                    ExcType::TypeError,
                    "shlex.join elements must be str.",
                ));
            }
            sh_quote_str(item.as_str().unwrap_or(""))?
        } else {
            sh_quote_scalar(item)?
        };
        parts.push(quoted);
    }
    Ok(parts.join(" "))
}

fn is_ascii_ident(s: &str) -> bool {
    let mut bytes = s.bytes();
    bytes
        .next()
        .is_some_and(|b| b.is_ascii_alphabetic() || b == b'_')
        && bytes.all(|b| b.is_ascii_alphanumeric() || b == b'_')
}

pub(super) fn sh_format_template(args: &CallArgs) -> Result<String, MontyException> {
    let Some(tmpl_obj) = args.arg(0) else {
        return Err(py_exc(
            ExcType::TypeError,
            "sh() requires a template string as its first positional argument.",
        ));
    };
    if tmpl_obj.type_name() != "str" {
        return Err(py_exc(ExcType::TypeError, "sh() template must be a str."));
    }
    let template = tmpl_obj.as_str().unwrap_or("");
    if template.contains('\0') {
        return Err(py_exc(
            ExcType::ValueError,
            "sh template must not contain NUL (U+0000).",
        ));
    }

    let mut used_pos = vec![false; args.args().len() - 1];
    let mut kw_map: HashMap<&str, ObjectRef<'_>> = HashMap::new();
    let mut kw_order: Vec<&str> = Vec::new();
    for (k, v) in args.kwargs() {
        let key = k.as_str().ok_or_else(|| {
            py_exc(
                ExcType::TypeError,
                "sh() keyword argument keys must be strings.",
            )
        })?;
        kw_order.push(key);
        kw_map.insert(key, v);
    }
    let mut used_kw: HashSet<&str> = HashSet::new();
    let mut auto_next: Option<usize> = None;
    let mut used_manual = false;

    let bytes = template.as_bytes();
    let mut i = 0;
    let mut out = String::with_capacity(template.len());
    while i < bytes.len() {
        match bytes[i] {
            b'{' if bytes.get(i + 1) == Some(&b'{') => {
                out.push('{');
                i += 2;
            }
            b'}' if bytes.get(i + 1) == Some(&b'}') => {
                out.push('}');
                i += 2;
            }
            b'}' => {
                return Err(py_exc(
                    ExcType::ValueError,
                    "Single '}' encountered in sh template.",
                ));
            }
            b'{' => {
                let start = i + 1;
                let mut end = start;
                while end < bytes.len() && bytes[end] != b'}' && bytes[end] != b'{' {
                    end += 1;
                }
                if end >= bytes.len() {
                    return Err(py_exc(
                        ExcType::ValueError,
                        "Single '{' encountered in sh template.",
                    ));
                }
                if bytes[end] == b'{' {
                    return Err(py_exc(
                        ExcType::ValueError,
                        "sh template placeholders only support {}, {0}, or {name}.",
                    ));
                }
                let field = &template[start..end];
                let val = if field.is_empty() {
                    if used_manual {
                        return Err(py_exc(
                            ExcType::ValueError,
                            "Cannot switch from manual to automatic field numbering in sh template.",
                        ));
                    }
                    let idx = auto_next.unwrap_or(0);
                    auto_next = Some(idx + 1);
                    let v = idx.checked_add(1).and_then(|p| args.arg(p)).ok_or_else(|| {
                        py_exc(
                            ExcType::IndexError,
                            "Replacement index out of range for positional args in sh template.",
                        )
                    })?;
                    used_pos[idx] = true;
                    v
                } else if field.bytes().all(|b| b.is_ascii_digit()) {
                    if auto_next.is_some() {
                        return Err(py_exc(
                            ExcType::ValueError,
                            "Cannot switch from automatic to manual field numbering in sh template.",
                        ));
                    }
                    used_manual = true;
                    let idx = field.parse::<usize>().map_err(|_| {
                        py_exc(
                            ExcType::IndexError,
                            format!("Replacement index {field} out of range for positional args in sh template."),
                        )
                    })?;
                    let v = idx.checked_add(1).and_then(|p| args.arg(p)).ok_or_else(|| {
                        py_exc(
                            ExcType::IndexError,
                            format!("Replacement index {idx} out of range for positional args in sh template."),
                        )
                    })?;
                    used_pos[idx] = true;
                    v
                } else if is_ascii_ident(field) {
                    let &v = kw_map
                        .get(field)
                        .ok_or_else(|| py_exc(ExcType::KeyError, format!("'{field}'")))?;
                    used_kw.insert(field);
                    v
                } else {
                    return Err(py_exc(
                        ExcType::ValueError,
                        "sh template placeholders only support {}, {0}, or {name}.",
                    ));
                };
                let formatted = if matches!(val.type_name(), "list" | "tuple") {
                    sh_join_sequence(val, false)?
                } else {
                    sh_quote_scalar(val)?
                };
                out.push_str(&formatted);
                i = end + 1;
            }
            _ => {
                let start = i;
                i += 1;
                while i < bytes.len() && bytes[i] != b'{' && bytes[i] != b'}' {
                    i += 1;
                }
                out.push_str(&template[start..i]);
            }
        }
    }

    let unused_pos = used_pos.iter().filter(|&&u| !u).count();
    let unused_kw: Vec<&str> = kw_order
        .into_iter()
        .filter(|k| !used_kw.contains(k))
        .collect();
    if unused_pos > 0 || !unused_kw.is_empty() {
        let mut details = Vec::new();
        if unused_pos > 0 {
            details.push(format!("{unused_pos} positional"));
        }
        if !unused_kw.is_empty() {
            details.push(format!("keyword {}", unused_kw.join(", ")));
        }
        return Err(py_exc(
            ExcType::ValueError,
            format!("Unused sh template arguments: {}.", details.join("; ")),
        ));
    }
    Ok(out)
}
