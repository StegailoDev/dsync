//! The little of XML that S3 needs.

/// Contents of all elements with a name, which must not contain each other.
pub fn all<'a>(xml: &'a str, name: &str) -> impl Iterator<Item = &'a str> {
    let open = format!("<{name}>");
    let close = format!("</{name}>");
    let mut rest = xml;
    std::iter::from_fn(move || {
        let start = rest.find(&open)? + open.len();
        let len = rest[start..].find(&close)?;
        let contents = &rest[start..start + len];
        rest = &rest[start + len + close.len()..];
        Some(contents)
    })
}

/// Text of the first element with a name.
pub fn text(xml: &str, name: &str) -> Option<String> {
    all(xml, name).next().map(unescape)
}

fn unescape(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let mut rest = s;
    while let Some(at) = rest.find('&') {
        out.push_str(&rest[..at]);
        rest = &rest[at..];
        let Some(end) = rest.find(';') else { break };
        let entity = &rest[1..end];
        let number = match entity.strip_prefix("#x") {
            Some(hex) => u32::from_str_radix(hex, 16).ok(),
            None => entity.strip_prefix('#').and_then(|n| n.parse().ok()),
        };
        let c = match entity {
            "lt" => Some('<'),
            "gt" => Some('>'),
            "amp" => Some('&'),
            "quot" => Some('"'),
            "apos" => Some('\''),
            _ => number.and_then(char::from_u32),
        };
        match c {
            Some(c) => out.push(c),
            None => out.push_str(&rest[..=end]),
        }
        rest = &rest[end + 1..];
    }
    out.push_str(rest);
    out
}

pub fn escape(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        match c {
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '&' => out.push_str("&amp;"),
            '"' => out.push_str("&quot;"),
            c if c.is_control() => out.push_str(&format!("&#{};", c as u32)),
            c => out.push(c),
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_and_writes() {
        let xml = "<R><C><Key>a&amp;b</Key></C><C><Key>&#1103;&quot;</Key></C></R>";
        let keys: Vec<_> = all(xml, "C").filter_map(|c| text(c, "Key")).collect();
        assert_eq!(keys, ["a&b", "я\""]);
        assert_eq!(text(xml, "Missing"), None);
        let odd = "<&>\"'\r я &amp;";
        assert_eq!(unescape(&escape(odd)), odd);
        assert_eq!(unescape("a & b"), "a & b");
    }
}
