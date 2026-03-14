# Python Regular Expressions — Practical Guide

> Everything you need to go from zero to confidently using regex in Python.

---

## 1. What Is Regex?

A **regular expression** (regex) is a pattern that describes a set of strings. Python's `re` module lets you search, match, extract, replace, and split text using these patterns.

```python
import re

result = re.search(r"hello", "say hello world")
print(result.group())  # "hello"
```

> **Always use raw strings** (`r"..."`) for regex patterns. This prevents Python from interpreting backslashes (e.g., `\n` stays as literal `\n` for the regex engine, not a newline).

---

## 2. Core Functions in the `re` Module

| Function | Purpose | Returns |
|----------|---------|---------|
| `re.search(pattern, string)` | Find **first** match anywhere in string | `Match` object or `None` |
| `re.match(pattern, string)` | Match only at the **start** of string | `Match` object or `None` |
| `re.fullmatch(pattern, string)` | Match the **entire** string | `Match` object or `None` |
| `re.findall(pattern, string)` | Find **all** non-overlapping matches | List of strings (or tuples if groups) |
| `re.finditer(pattern, string)` | Like findall but returns **iterator** of Match objects | Iterator |
| `re.sub(pattern, repl, string)` | **Replace** all matches with `repl` | New string |
| `re.split(pattern, string)` | **Split** string at each match | List of strings |
| `re.compile(pattern)` | Pre-compile a pattern for reuse | `Pattern` object |

### Match Object Essentials

```python
m = re.search(r"(\d+)-(\d+)", "Order 123-456 confirmed")
m.group()    # "123-456"  — full match
m.group(0)   # "123-456"  — same as above
m.group(1)   # "123"      — first capture group
m.group(2)   # "456"      — second capture group
m.groups()   # ("123", "456") — all groups as tuple
m.start()    # 6          — start index of match
m.end()      # 13         — end index of match
m.span()     # (6, 13)    — (start, end) tuple
```

---

## 3. Pattern Syntax — Building Blocks

### 3.1 Literal Characters

Most characters match themselves: `a` matches `"a"`, `hello` matches `"hello"`.

**Metacharacters** have special meaning and must be escaped with `\` to match literally:

```
.  ^  $  *  +  ?  {  }  [  ]  \  |  (  )
```

```python
re.search(r"\$10\.99", "Price is $10.99")  # matches "$10.99"
```

### 3.2 Character Classes `[...]`

| Pattern | Matches |
|---------|---------|
| `[abc]` | Any one of a, b, or c |
| `[a-z]` | Any lowercase letter |
| `[A-Z]` | Any uppercase letter |
| `[0-9]` | Any digit |
| `[a-zA-Z0-9]` | Any alphanumeric character |
| `[^abc]` | Any character EXCEPT a, b, c |
| `[^0-9]` | Any non-digit |

```python
re.findall(r"[aeiou]", "Hello World")  # ['e', 'o', 'o']
```

### 3.3 Shorthand Character Classes

| Shorthand | Equivalent | Meaning |
|-----------|------------|---------|
| `\d` | `[0-9]` | Digit |
| `\D` | `[^0-9]` | Non-digit |
| `\w` | `[a-zA-Z0-9_]` | Word character |
| `\W` | `[^a-zA-Z0-9_]` | Non-word character |
| `\s` | `[ \t\n\r\f\v]` | Whitespace |
| `\S` | `[^ \t\n\r\f\v]` | Non-whitespace |
| `.` | (almost anything) | Any char EXCEPT newline (by default) |

```python
re.findall(r"\d+", "I have 3 cats and 12 dogs")  # ['3', '12']
re.findall(r"\w+", "hello, world!")                # ['hello', 'world']
```

### 3.4 Anchors (Position, Not Characters)

| Anchor | Matches |
|--------|---------|
| `^` | Start of string (or line with `re.MULTILINE`) |
| `$` | End of string (or line with `re.MULTILINE`) |
| `\b` | Word boundary (between `\w` and `\W`) |
| `\B` | NOT a word boundary | It is primarily used for "whole word" searches to prevent matching a substring inside a larger word. 

```python
re.search(r"^Hello", "Hello World")    # matches "Hello"
re.search(r"^Hello", "Say Hello")      # None — not at start
re.search(r"\bcat\b", "a cat sat")     # matches "cat"
re.search(r"\bcat\b", "concatenate")   # None — "cat" is not a whole word
```

### 3.5 Quantifiers (How Many Times)

| Quantifier | Meaning |
|------------|---------|
| `*` | 0 or more (greedy) |
| `+` | 1 or more (greedy) |
| `?` | 0 or 1 (optional) |
| `{n}` | Exactly n times |
| `{n,}` | n or more times |
| `{n,m}` | Between n and m times (inclusive) |

All quantifiers are **greedy** by default (match as much as possible).  
Add `?` after any quantifier to make it **lazy** (match as little as possible):

```python
text = "<b>bold</b> and <i>italic</i>"

re.findall(r"<.*>", text)    # ['<b>bold</b> and <i>italic</i>'] — greedy
re.findall(r"<.*?>", text)   # ['<b>', '</b>', '<i>', '</i>']     — lazy
```

### 3.6 Greedy vs Lazy — Quick Reference

| Greedy | Lazy | Meaning |
|--------|------|---------|
| `*` | `*?` | 0 or more |
| `+` | `+?` | 1 or more |
| `?` | `??` | 0 or 1 |
| `{n,m}` | `{n,m}?` | n to m |

---

## 4. Groups and Alternation

### 4.1 Capture Groups `(...)`

Parentheses create **capture groups** — they group sub-patterns AND capture the matched text.

```python
m = re.search(r"(\w+)@(\w+)\.(\w+)", "user@gmail.com")
m.group(1)   # "user"
m.group(2)   # "gmail"
m.group(3)   # "com"
```

### 4.2 Named Groups `(?P<name>...)`

Give groups meaningful names instead of numbers:

```python
m = re.search(r"(?P<year>\d{4})-(?P<month>\d{2})-(?P<day>\d{2})", "2026-03-14")
m.group("year")    # "2026"
m.group("month")   # "03"
m.group("day")     # "14"
m.groupdict()      # {'year': '2026', 'month': '03', 'day': '14'}
```

### 4.3 Non-Capturing Groups `(?:...)`

Group without capturing (useful when you need grouping for quantifiers but don't need the match):

```python
# Match "http" or "https" without capturing the "s?"
re.findall(r"(?:https?://)\S+", "Visit https://example.com or http://test.org")
# ['https://example.com', 'http://test.org']
```

### 4.4 Alternation `|`

The pipe `|` means OR:

```python
re.findall(r"cat|dog", "I have a cat and a dog")  # ['cat', 'dog']

# Use groups to limit alternation scope
re.findall(r"gr(a|e)y", "gray and grey")  # ['a', 'e'] — returns groups!
re.findall(r"gr(?:a|e)y", "gray and grey")  # ['gray', 'grey'] — non-capturing
```

> **Gotcha with `findall` and groups**: If your pattern has capture groups, `findall` returns the group contents, not the full match. Use `(?:...)` to avoid this.

---

## 5. Common Patterns — Cheat Sheet

```python
# Email (simplified)
r"[\w.+-]+@[\w-]+\.[\w.]+"

# Phone (US-style, flexible)
r"\(?\d{3}\)?[-.\s]?\d{3}[-.\s]?\d{4}"

# Date (YYYY-MM-DD)
r"\d{4}-\d{2}-\d{2}"

# IP Address (basic)
r"\d{1,3}\.\d{1,3}\.\d{1,3}\.\d{1,3}"

# URL (simplified)
r"https?://\S+"

# Hex color
r"#[0-9a-fA-F]{6}\b"

# Integer or decimal
r"-?\d+\.?\d*"

# Words in ALL CAPS
r"\b[A-Z]{2,}\b"
```

---

## 6. `re.sub` — Search and Replace

```python
# Basic replacement
re.sub(r"\d+", "NUM", "I have 3 cats and 12 dogs")
# "I have NUM cats and NUM dogs"

# Using a group reference in replacement
re.sub(r"(\w+), (\w+)", r"\2 \1", "Doe, John")
# "John Doe"

# Using a function for replacement
def censor(match):
    return "*" * len(match.group())

re.sub(r"\b(damn|hell)\b", censor, "what the hell", flags=re.IGNORECASE)
# "what the ****"
```

---

## 7. `re.split` — Split on Patterns

```python
# Split on one or more whitespace
re.split(r"\s+", "hello   world   foo")
# ['hello', 'world', 'foo']

# Split on comma with optional whitespace
re.split(r",\s*", "a, b,c,  d")
# ['a', 'b', 'c', 'd']

# Split on multiple delimiters
re.split(r"[;,|]", "a;b,c|d")
# ['a', 'b', 'c', 'd']

# Limit splits
re.split(r"-", "a-b-c-d", maxsplit=2)
# ['a', 'b', 'c-d']
```

---

## 8. Flags

| Flag | Short | Effect |
|------|-------|--------|
| `re.IGNORECASE` | `re.I` | Case-insensitive matching |
| `re.MULTILINE` | `re.M` | `^` and `$` match start/end of each line |
| `re.DOTALL` | `re.S` | `.` matches newlines too |
| `re.VERBOSE` | `re.X` | Allow comments and whitespace in pattern |

```python
# IGNORECASE
re.findall(r"hello", "Hello HELLO hello", re.I)  # ['Hello', 'HELLO', 'hello']

# VERBOSE — for complex patterns
pattern = re.compile(r"""
    (?P<year>\d{4})     # Year
    -
    (?P<month>\d{2})    # Month
    -
    (?P<day>\d{2})      # Day
""", re.VERBOSE)
```

---

## 9. Lookahead and Lookbehind (Zero-Width Assertions)

These check if something exists before/after the current position **without consuming characters**.

| Syntax | Name | Meaning |
|--------|------|---------|
| `(?=...)` | Positive lookahead | Followed by ... |
| `(?!...)` | Negative lookahead | NOT followed by ... |
| `(?<=...)` | Positive lookbehind | Preceded by ... |
| `(?<!...)` | Negative lookbehind | NOT preceded by ... |

```python
# Find digits followed by "px"
re.findall(r"\d+(?=px)", "12px 5em 30px")  # ['12', '30']

# Find digits NOT followed by "px"
re.findall(r"\d+(?!px)", "12px 5em 30px")  # ['1', '5', '3']
# Note: '1' and '3' because \d+ is greedy; the unfollowed portions match

# Find word after "$"
re.findall(r"(?<=\$)\d+", "Price: $100, €200, $50")  # ['100', '50']

# Find word NOT preceded by "#"
re.findall(r"(?<!#)\b\w+\b", "#tag word #hash other")
```

> **Lookbehind limitation**: In Python's `re`, lookbehind must be **fixed-width** (no `*`, `+`, or `{n,m}`). Use the `regex` third-party library if you need variable-length lookbehind.

---

## 10. Practical Tips

1. **Test incrementally** — build patterns piece by piece, testing each part.
2. **Use raw strings** — always `r"..."` to avoid backslash confusion.
3. **`findall` with groups** — remember it returns group content, not full match.
4. **Anchor when possible** — `^`, `$`, `\b` prevent unintended partial matches.
5. **Prefer specific over generic** — `\d{3}` is better than `\d+` when you know the length.
6. **Lazy when parsing tags/delimiters** — `.*?` prevents over-matching in HTML/XML/etc.
7. **Compile for reuse** — use `re.compile()` when applying the same pattern in a loop.
8. **Use online testers** — [regex101.com](https://regex101.com) (select Python flavor) is great for debugging.

---

## Quick Reference Card

```
.        any char (not newline)     \d  digit      \s  whitespace     \w  word char
^        start of string            \D  non-digit  \S  non-ws         \W  non-word
$        end of string              \b  word boundary
[abc]    char class                 [^abc]  negated class
(...)    capture group              (?:...) non-capture group
(?P<n>.) named group                \1      backreference to group 1
a|b      alternation (or)
*        0+     +   1+     ?   0 or 1     {n}  exactly n    {n,m}  n to m
*?       lazy   +?  lazy   ??  lazy       {n,m}? lazy
(?=...)  lookahead     (?!...)  neg lookahead
(?<=.) lookbehind    (?<!.) neg lookbehind
```
