"""
Python Regex Practice — Solutions
Reference: regex_guide.md in this folder
"""

import re


# ============================================================
# Q1: Extract All Numbers
# ============================================================
# \d+ matches one or more digits. findall returns all non-overlapping matches.

text_q1 = "Room 204 has 3 beds and 12 chairs"
result_q1 = re.findall(r"\d+", text_q1)
print(f"Q1: {result_q1}")
# ['204', '3', '12']


# ============================================================
# Q2: Validate Email Format
# ============================================================
# Pattern breakdown:
#   [\w.+-]+     → one or more word chars, dots, plus signs, hyphens (local part)
#   @            → literal @
#   [\w-]+       → one or more word chars or hyphens (domain)
#   \.           → literal dot
#   [a-zA-Z]{2,4} → 2 to 4 alphabetic chars (TLD)
#
# fullmatch ensures the ENTIRE string must match, not just a substring.

def is_valid_email(email):
    return bool(re.fullmatch(r"[\w.+-]+@[\w-]+\.[a-zA-Z]{2,4}", email))

test_emails = [
    ("user@example.com", True),
    ("first.last+tag@company.co", True),
    ("hello_world@test.org", True),
    ("@example.com", False),
    ("user@.com", False),
    ("user@com", False),
    ("no-at-sign.com", False),
    ("user@example.toolongext", False),
]

print("Q2:")
for email, expected in test_emails:
    got = is_valid_email(email)
    status = "✓" if got == expected else "✗"
    print(f"  {status} is_valid_email('{email}') = {got}  (expected {expected})")


# ============================================================
# Q3: Extract Date Components
# ============================================================
# Named groups: (?P<name>...) capture into a dictionary via groupdict().
# re.search finds the first match anywhere in the string.

def extract_date(text):
    m = re.search(r"(?P<year>\d{4})-(?P<month>\d{2})-(?P<day>\d{2})", text)
    return m.groupdict() if m else None

print(f"\nQ3a: {extract_date('The event is on 2026-03-14 at noon')}")
# {'year': '2026', 'month': '03', 'day': '14'}
print(f"Q3b: {extract_date('No date here')}")
# None


# ============================================================
# Q4: Replace Sensitive Data
# ============================================================
# Pattern: (\d{3})-(\d{3})-(\d{4})
# We want to keep only the last group (\3) and mask the others.
# Replacement uses \3 backreference to insert the last 4 digits.

text_q4 = "Call me at 415-555-1234 or 800-123-4567"
result_q4 = re.sub(r"\d{3}-\d{3}-(\d{4})", r"***-***-\1", text_q4)
print(f"\nQ4: {result_q4}")
# "Call me at ***-***-1234 or ***-***-4567"

# Alternative: capture all groups and reference specifically
# re.sub(r"(\d{3})-(\d{3})-(\d{4})", r"***-***-\3", text_q4)


# ============================================================
# Q5: Split on Multiple Delimiters
# ============================================================
# [,;|\t] matches any of the delimiters.
# \s* on both sides handles optional whitespace around delimiters.
# This gives clean tokens without extra spaces.

text_q5 = "apple, banana; cherry|date\telderberry"
result_q5 = re.split(r"\s*[,;|\t]\s*", text_q5)
print(f"\nQ5: {result_q5}")
# ['apple', 'banana', 'cherry', 'date', 'elderberry']


# ============================================================
# Q6: Find Words Starting with a Capital Letter
# ============================================================
# \b          → word boundary (ensures we're at the start of a word)
# [A-Z]       → first char is uppercase
# [a-zA-Z]*   → rest of the word (zero or more letters)
#
# Using [a-zA-Z]* instead of \w* to exclude digits/underscores.

text_q6 = "Alice went to New York and met Bob"
result_q6 = re.findall(r"\b[A-Z][a-zA-Z]*", text_q6)
print(f"\nQ6: {result_q6}")
# ['Alice', 'New', 'York', 'Bob']


# ============================================================
# Q7: Extract Key-Value Pairs
# ============================================================
# (\w+)=(\w+) captures key and value as two groups.
# findall with groups returns a list of tuples: [('host','localhost'), ...]
# dict() converts the list of tuples to a dictionary.

text_q7 = "host=localhost port=5432 db=myapp user=admin"
result_q7 = dict(re.findall(r"(\w+)=(\w+)", text_q7))
print(f"\nQ7: {result_q7}")
# {'host': 'localhost', 'port': '5432', 'db': 'myapp', 'user': 'admin'}


# ============================================================
# Q8: Password Strength Validator
# ============================================================
# Strategy: use multiple lookaheads at position 0 to assert each rule,
# then match the actual characters with .{8,}.
#
# Pattern breakdown:
#   (?=.*[A-Z])       → at least one uppercase letter somewhere
#   (?=.*[a-z])       → at least one lowercase letter somewhere
#   (?=.*\d)          → at least one digit somewhere
#   (?=.*[@#$%^&+=!]) → at least one special char somewhere
#   .{8,}             → at least 8 characters total
#
# fullmatch ensures the entire password is validated.

def is_strong_password(pw):
    pattern = r"(?=.*[A-Z])(?=.*[a-z])(?=.*\d)(?=.*[@#$%^&+=!]).{8,}"
    return bool(re.fullmatch(pattern, pw))

test_passwords = [
    ("Abc1@xyz", True),
    ("ALLCAPS1@", False),      # no lowercase
    ("alllower1@", False),     # no uppercase
    ("NoDigit@here", False),   # no digit
    ("NoSpecial1a", False),    # no special char
    ("Sh1@", False),           # too short
    ("C0mpl3x#Pass!", True),
]

print("\nQ8:")
for pw, expected in test_passwords:
    got = is_strong_password(pw)
    status = "✓" if got == expected else "✗"
    print(f"  {status} is_strong_password('{pw}') = {got}  (expected {expected})")


# ============================================================
# Q9: Clean Messy Whitespace
# ============================================================
# \s+ matches one or more whitespace characters (space, tab, newline, etc.)
# re.sub replaces each match with a single space.
# .strip() removes leading/trailing spaces from the result.

text_q9 = "  Hello   world  \t\n  foo   bar  "
result_q9 = re.sub(r"\s+", " ", text_q9).strip()
print(f"\nQ9: '{result_q9}'")
# 'Hello world foo bar'


# ============================================================
# Q10: Extract Hashtags
# ============================================================
# #(\w+) matches # followed by one or more word characters.
# The parentheses capture ONLY the word part (without #).
# findall returns group content when groups are present.

text_q10 = "Loving #Python and #Regex! #100DaysOfCode is great."
result_q10 = re.findall(r"#(\w+)", text_q10)
print(f"\nQ10: {result_q10}")
# ['Python', 'Regex', '100DaysOfCode']
