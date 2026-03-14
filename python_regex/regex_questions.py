"""
Python Regex Practice — Questions
Difficulty: Beginner → Intermediate
Reference: regex_guide.md in this folder

Instructions:
  - Each question has sample input and expected output.
  - Write your solution using the `re` module.
  - Run this file to test: python3 regex_questions.py
"""

import re


# ============================================================
# Q1: Extract All Numbers
# Topics: re.findall, \d+
# ============================================================
"""
Given a string, extract all integers (sequences of digits) as a list of strings.

Input:  "Room 204 has 3 beds and 12 chairs"
Output: ['204', '3', '12']
"""

text_q1 = "Room 204 has 3 beds and 12 chairs"

# Your solution:
result_q1 = re.findall(r'\d', text_q1)  # replace with your code

print(f"Q1: {result_q1}")


# ============================================================
# Q2: Validate Email Format
# Topics: re.fullmatch, character classes, anchors
# ============================================================
"""
Write a regex that checks if a string is a validly-formatted email.
Rules (simplified):
  - One or more word chars, dots, plus signs, or hyphens before @
  - One or more word chars or hyphens after @
  - A dot followed by 2-4 alphabetic chars at the end

Valid:   "user@example.com", "first.last+tag@company.co"
Invalid: "@example.com", "user@.com", "user@com", "user@example.toolongext"
"""

def is_valid_email(email):
    # Your solution:
    pass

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
# Topics: Named groups (?P<name>...), re.search
# ============================================================
"""
Extract year, month, and day from a date string in "YYYY-MM-DD" format.
Return a dictionary like {'year': '2026', 'month': '03', 'day': '14'}.
Return None if the string doesn't contain a valid date.

Input:  "The event is on 2026-03-14 at noon"
Output: {'year': '2026', 'month': '03', 'day': '14'}

Input:  "No date here"
Output: None
"""

def extract_date(text):
    # Your solution:
    pass

print(f"\nQ3a: {extract_date('The event is on 2026-03-14 at noon')}")
print(f"Q3b: {extract_date('No date here')}")


# ============================================================
# Q4: Replace Sensitive Data
# Topics: re.sub, capture groups, backreferences
# ============================================================
"""
Mask phone numbers in text. Replace all digits of a phone number
with '*' except the last 4 digits.

Phone format: "XXX-XXX-XXXX" (3 digits, dash, 3 digits, dash, 4 digits)

Input:  "Call me at 415-555-1234 or 800-123-4567"
Output: "Call me at ***-***-1234 or ***-***-4567"
"""

text_q4 = "Call me at 415-555-1234 or 800-123-4567"

# Your solution:
result_q4 = None  # replace with your code

print(f"\nQ4: {result_q4}")


# ============================================================
# Q5: Split on Multiple Delimiters
# Topics: re.split, character classes
# ============================================================
"""
Split a string on any of these delimiters: comma, semicolon, pipe, or tab.
Ignore any whitespace around delimiters.

Input:  "apple, banana; cherry|date\telderberry"
Output: ['apple', 'banana', 'cherry', 'date', 'elderberry']
"""

text_q5 = "apple, banana; cherry|date\telderberry"

# Your solution:
result_q5 = None  # replace with your code

print(f"\nQ5: {result_q5}")


# ============================================================
# Q6: Find Words Starting with a Capital Letter
# Topics: \b word boundary, character classes, re.findall
# ============================================================
"""
Find all words that start with an uppercase letter.

Input:  "Alice went to New York and met Bob"
Output: ['Alice', 'New', 'York', 'Bob']
"""

text_q6 = "Alice went to New York and met Bob"

# Your solution:
result_q6 = None  # replace with your code

print(f"\nQ6: {result_q6}")


# ============================================================
# Q7: Extract Key-Value Pairs
# Topics: re.findall with groups, (\w+)=(\w+)
# ============================================================
"""
Extract all key=value pairs from a config-like string.
Return a dictionary.

Input:  "host=localhost port=5432 db=myapp user=admin"
Output: {'host': 'localhost', 'port': '5432', 'db': 'myapp', 'user': 'admin'}
"""

text_q7 = "host=localhost port=5432 db=myapp user=admin"

# Your solution:
result_q7 = None  # replace with your code

print(f"\nQ7: {result_q7}")


# ============================================================
# Q8: Password Strength Validator
# Topics: Lookaheads (?=...), re.fullmatch
# ============================================================
"""
A strong password must satisfy ALL of these:
  - At least 8 characters long
  - Contains at least one uppercase letter
  - Contains at least one lowercase letter
  - Contains at least one digit
  - Contains at least one special character from: @#$%^&+=!

Write a function that returns True/False.
Hint: use multiple positive lookaheads at the start of the pattern.
"""

def is_strong_password(pw):
    # Your solution:
    pass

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
# Topics: re.sub, \s+, strip
# ============================================================
"""
Normalize whitespace in a string:
  - Replace any sequence of whitespace (spaces, tabs, newlines) with a single space
  - Strip leading/trailing whitespace

Input:  "  Hello   world  \t\n  foo   bar  "
Output: "Hello world foo bar"
"""

text_q9 = "  Hello   world  \t\n  foo   bar  "

# Your solution:
result_q9 = None  # replace with your code

print(f"\nQ9: '{result_q9}'")


# ============================================================
# Q10: Extract Hashtags
# Topics: re.findall, \b, practical pattern
# ============================================================
"""
Extract all hashtags from a social media post.
A hashtag starts with # followed by one or more word characters.
Return them WITHOUT the # symbol.

Input:  "Loving #Python and #Regex! #100DaysOfCode is great."
Output: ['Python', 'Regex', '100DaysOfCode']
"""

text_q10 = "Loving #Python and #Regex! #100DaysOfCode is great."

# Your solution:
result_q10 = None  # replace with your code

print(f"\nQ10: {result_q10}")
