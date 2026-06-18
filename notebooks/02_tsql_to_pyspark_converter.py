# Databricks notebook source
# Install sqlglot library
%pip install sqlglot

# COMMAND ----------

# Restart Python to load the newly installed package
%restart_python

# COMMAND ----------

# SECTION 1: IMPORTS & SETUP
# Import required libraries for T-SQL parsing and conversion

import sqlglot
from sqlglot import exp, parse_one
import re
from typing import Dict, List, Tuple

print("✅ All libraries imported successfully")
print(f"sqlglot version: {sqlglot.__version__}")

# COMMAND ----------

# SECTION 2: FUNCTION MAPPING DICTIONARY
# Maps T-SQL function names to PySpark F.function() equivalents

FUNCTION_MAPPING = {
    # Aggregation Functions
    'sum': 'F.sum',
    'count': 'F.count',
    'avg': 'F.avg',
    'max': 'F.max',
    'min': 'F.min',
    'count_distinct': 'F.countDistinct',
    
    # String Functions
    'upper': 'F.upper',
    'lower': 'F.lower',
    'substring': 'F.substring',
    'length': 'F.length',
    'ltrim': 'F.ltrim',
    'rtrim': 'F.rtrim',
    'trim': 'F.trim',
    'concat': 'F.concat',
    'coalesce': 'F.coalesce',
    'cast': 'F.cast',
    
    # Date Functions
    'year': 'F.year',
    'month': 'F.month',
    'day': 'F.dayofmonth',
    'datediff': 'F.datediff',
    'dateadd': 'F.date_add',
    'getdate': 'F.current_timestamp',
    'current_timestamp': 'F.current_timestamp',
    'to_date': 'F.to_date',
    'date_format': 'F.date_format',
    
    # Math Functions
    'abs': 'F.abs',
    'round': 'F.round',
    'floor': 'F.floor',
    'ceil': 'F.ceil',
    'sqrt': 'F.sqrt',
    'power': 'F.pow',
    
    # Conditional Functions
    'case': 'case/when',  # Handled separately
    'isnull': 'F.coalesce',
    'ifnull': 'F.coalesce',
}

print(f"✅ Function mapping created with {len(FUNCTION_MAPPING)} mappings")
print("Sample mappings:")
print(f"  SUM → {FUNCTION_MAPPING['sum']}")
print(f"  UPPER → {FUNCTION_MAPPING['upper']}")
print(f"  DATEDIFF → {FUNCTION_MAPPING['datediff']}")

# COMMAND ----------

# SECTION 3: CLAUSE MAPPING DICTIONARY
# Maps T-SQL clauses to PySpark methods

CLAUSE_MAPPING = {
    'where': '.filter()',
    'group_by': '.groupBy()',
    'order_by': '.orderBy()',
    'limit': '.limit()',
    'having': '.filter()',  # Applied after groupBy
    'distinct': '.distinct()',
    'join': '.join()',
}

# Join type mappings
JOIN_TYPE_MAPPING = {
    'inner': 'inner',
    'left': 'left',
    'right': 'right',
    'full': 'outer',
    'cross': 'cross',
}

print(f"✅ Clause mapping created")
print("SQL → PySpark method mappings:")
for sql_clause, pyspark_method in list(CLAUSE_MAPPING.items())[:4]:
    print(f"  {sql_clause.upper()} → {pyspark_method}")

# COMMAND ----------

# SECTION 4: HELPER FUNCTIONS
# These functions do the actual conversion work

def extract_column_name(expr) -> str:
    """Extract column name from sqlglot expression"""
    if hasattr(expr, 'name'):
        return expr.name
    return str(expr)

def translate_condition(condition) -> str:
    """
    Translate T-SQL WHERE/HAVING condition to PySpark filter
    
    T-SQL: WHERE amount > 100 AND status = 'delivered'
    Output: (F.col("amount") > 100) & (F.col("status") == "delivered")
    """
    if condition is None:
        return None
    
    condition_str = str(condition)
    
    # Replace T-SQL operators with PySpark operators
    # AND → &, OR → |, = → ==
    condition_str = condition_str.replace(' AND ', ' & ')
    condition_str = condition_str.replace(' and ', ' & ')
    condition_str = condition_str.replace(' OR ', ' | ')
    condition_str = condition_str.replace(' or ', ' | ')
    
    # Add F.col() around column names (simplified approach)
    # This is a basic implementation - production would be more complex
    words = condition_str.split()
    translated_words = []
    
    for word in words:
        if word not in ['&', '|', '(', ')', '==', '>', '<', '>=', '<=', '!=']:
            if not word.startswith('"') and not word.startswith("'"):
                # Wrap in F.col() if it looks like a column name
                if word.isidentifier():
                    word = f'F.col("{word}")'
        translated_words.append(word)
    
    return ' '.join(translated_words)

def get_dataframe_name(table_name: str) -> str:
    """
    Convert table name to dataframe variable name
    raw_orders → raw_orders_df
    customers → customers_df
    """
    if not table_name.endswith('_df'):
        return f"{table_name}_df"
    return table_name

def build_select_columns(select_expressions) -> List[str]:
    """
    Extract SELECT columns and handle aliases
    Returns list of column references for .select()
    """
    columns = []
    
    if select_expressions is None:
        return ['*']
    
    for expr in select_expressions:
        if hasattr(expr, 'alias'):
            col_name = extract_column_name(expr)
            alias = expr.alias
            columns.append(f'F.col("{col_name}").alias("{alias}")')
        else:
            col_name = extract_column_name(expr)
            columns.append(f'F.col("{col_name}")')
    
    return columns

print("✅ Helper functions created successfully")
print("Functions available:")
print("  - extract_column_name()")
print("  - translate_condition()")
print("  - get_dataframe_name()")
print("  - build_select_columns()")

# COMMAND ----------

# SECTION 4B: DATE FUNCTION HANDLER
# Convert T-SQL date functions to PySpark equivalents

import re

def convert_date_functions_in_expression(expression: str) -> str:
    """
    Convert T-SQL date functions to PySpark in a filter/select expression
    
    Examples:
    YEAR(col) → F.year(F.col("col"))
    MONTH(col) → F.month(F.col("col"))
    DATEDIFF(day, a, b) → F.datediff(F.col("a"), F.col("b"))
    """
    
    result = expression
    
    # YEAR function: YEAR(col) → F.year(F.col("col"))
    # Pattern: YEAR(something)
    result = re.sub(
        r'YEAR\s*\(\s*([a-zA-Z0-9_.]+)\s*\)',
        lambda m: f'F.year(F.col("{m.group(1).split(".")[-1]}"))',
        result,
        flags=re.IGNORECASE
    )
    
    # MONTH function: MONTH(col) → F.month(F.col("col"))
    result = re.sub(
        r'MONTH\s*\(\s*([a-zA-Z0-9_.]+)\s*\)',
        lambda m: f'F.month(F.col("{m.group(1).split(".")[-1]}"))',
        result,
        flags=re.IGNORECASE
    )
    
    # DAY function: DAY(col) → F.dayofmonth(F.col("col"))
    result = re.sub(
        r'DAY\s*\(\s*([a-zA-Z0-9_.]+)\s*\)',
        lambda m: f'F.dayofmonth(F.col("{m.group(1).split(".")[-1]}"))',
        result,
        flags=re.IGNORECASE
    )
    
    # DATEDIFF function: DATEDIFF(day, col1, col2) → F.datediff(col2, col1)
    result = re.sub(
        r'DATEDIFF\s*\(\s*day\s*,\s*([a-zA-Z0-9_.]+)\s*,\s*([a-zA-Z0-9_.]+)\s*\)',
        lambda m: f'F.datediff(F.col("{m.group(2).split(".")[-1]}"), F.col("{m.group(1).split(".")[-1]}"))',
        result,
        flags=re.IGNORECASE
    )
    
    return result

print("✅ Date function handler created!")
print("")
print("Supported conversions:")
print("  YEAR(col) → F.year(F.col('col'))")
print("  MONTH(col) → F.month(F.col('col'))")
print("  DAY(col) → F.dayofmonth(F.col('col'))")
print("  DATEDIFF(day, col1, col2) → F.datediff(F.col('col2'), F.col('col1'))")

# COMMAND ----------

# SECTION 4C: TEST DATE FUNCTION HANDLER

print("Testing date function conversion...")
print("=" * 80)
print("")

# Test 1: YEAR function
test1 = "WHERE YEAR(order_purchase_timestamp) == 2018"
result1 = convert_date_functions_in_expression(test1)
print(f"Test 1 - YEAR function:")
print(f"  Input:  {test1}")
print(f"  Output: {result1}")
print(f"  Status: {'✅ PASS' if 'F.year' in result1 else '❌ FAIL'}")
print("")

# Test 2: MONTH function
test2 = "MONTH(o.order_purchase_timestamp) > 5"
result2 = convert_date_functions_in_expression(test2)
print(f"Test 2 - MONTH function:")
print(f"  Input:  {test2}")
print(f"  Output: {result2}")
print(f"  Status: {'✅ PASS' if 'F.month' in result2 else '❌ FAIL'}")
print("")

# Test 3: Multiple date functions
test3 = "YEAR(a.date_col) == 2020 AND MONTH(b.date_col) > 3"
result3 = convert_date_functions_in_expression(test3)
print(f"Test 3 - Multiple date functions:")
print(f"  Input:  {test3}")
print(f"  Output: {result3}")
print(f"  Status: {'✅ PASS' if result3.count('F.') == 2 else '❌ FAIL'}")
print("")

print("=" * 80)
print("Date function handler is ready! ✅")

# COMMAND ----------

def remove_table_aliases(expression: str) -> str:
    """
    Convert table.column references to just column names.
    Excludes F. since that's the PySpark functions namespace, not a table alias.
    Handles aliases of any length (o., orders., cte_name., etc.)
    """
    result = expression
    result = re.sub(
        r'\b(?!F\.)([a-zA-Z_][a-zA-Z0-9_]*)\.([a-zA-Z_][a-zA-Z0-9_]*)\b',
        r'\2',
        result
    )
    return result

print("✅ Alias handler generalized to support multi-character aliases")

# COMMAND ----------

# SECTION 4E: TEST TABLE ALIAS HANDLER

print("Testing table alias removal...")
print("=" * 80)
print("")

# Test 1: Single alias
test1 = "o.order_status = 'delivered'"
result1 = remove_table_aliases(test1)
print(f"Test 1 - Single alias:")
print(f"  Input:  {test1}")
print(f"  Output: {result1}")
print(f"  Status: {'✅ PASS' if 'o.' not in result1 else '❌ FAIL'}")
print("")

# Test 2: Multiple aliases
test2 = "o.order_status = 'delivered' AND p.payment_value > 50"
result2 = remove_table_aliases(test2)
print(f"Test 2 - Multiple aliases:")
print(f"  Input:  {test2}")
print(f"  Output: {result2}")
print(f"  Status: {'✅ PASS' if 'o.' not in result2 and 'p.' not in result2 else '❌ FAIL'}")
print("")

# Test 3: With date functions and aliases
test3 = "YEAR(o.order_purchase_timestamp) = 2018 AND c.customer_state = 'SP'"
result3 = remove_table_aliases(test3)
print(f"Test 3 - With aliases and columns:")
print(f"  Input:  {test3}")
print(f"  Output: {result3}")
print(f"  Status: {'✅ PASS' if result3.count('.') == 0 else '❌ FAIL'}")
print("")

print("=" * 80)
print("Table alias handler is ready! ✅")

# COMMAND ----------

# SECTION 4F: ROBUST CONDITION TRANSLATOR
# Replaces the old string-replace-chain approach with proper AND/OR splitting

def wrap_single_condition(cond: str) -> str:
    """
    Wrap ONE atomic comparison into a valid PySpark boolean expression.
    Handles plain columns ('payment_value > 100') and already-converted
    function calls ('F.year(F.col("x")) == 2018').
    """
    cond = cond.strip()
    if not cond:
        return cond

    # Normalize lone '=' to '==' without touching >=, <=, !=, ==
    cond = re.sub(r'(?<![<>=!])=(?!=)', '==', cond)

    # Already a PySpark expression (from date function conversion, or
    # from HAVING aggregate substitution) -> just parenthesize it
    if cond.startswith('F.'):
        return f'({cond})'

    # Plain column comparison: column OP value
    match = re.match(r'^([a-zA-Z_][a-zA-Z0-9_]*)\s*(==|!=|>=|<=|>|<)\s*(.+)$', cond)
    if match:
        col, op, value = match.groups()
        return f'(F.col("{col}") {op} {value})'

    # Fallback - return wrapped as-is rather than silently dropping it
    return f'({cond})'


def translate_where_or_having(condition_str: str) -> str:
    """
    Translate a full WHERE/HAVING condition string (which may contain
    multiple AND/OR clauses) into a valid PySpark filter expression.
    """
    # Step 1: strip table aliases (o.col -> col)
    condition_str = remove_table_aliases(condition_str)

    # Step 2: convert date functions BEFORE splitting on AND/OR
    condition_str = convert_date_functions_in_expression(condition_str)

    # Step 3: split on top-level AND / OR, keeping the operator
    tokens = re.split(r'\s+(AND|OR)\s+', condition_str, flags=re.IGNORECASE)

    translated = []
    for tok in tokens:
        tok_stripped = tok.strip()
        if tok_stripped.upper() == 'AND':
            translated.append('&')
        elif tok_stripped.upper() == 'OR':
            translated.append('|')
        else:
            translated.append(wrap_single_condition(tok_stripped))

    return ' '.join(translated)


def translate_having_condition(having_str: str, agg_alias_map: dict) -> str:
    """
    Translate HAVING by first substituting raw aggregate function calls
    (COUNT(*), SUM(col), etc.) with the actual alias used in .agg(),
    then running the same AND/OR translator.
    """
    result = having_str

    # COUNT(*) is special-cased since it has no column argument
    if "count(*)" in agg_alias_map:
        result = re.sub(
            r'COUNT\s*\(\s*\*\s*\)',
            f"F.col('{agg_alias_map['count(*)']}')",
            result,
            flags=re.IGNORECASE
        )

    # All other aggregates: sum(col), avg(col), max(col), min(col), count(col)
    for func_pattern, alias in agg_alias_map.items():
        if func_pattern == "count(*)":
            continue
        m = re.match(r'(\w+)\((.+)\)', func_pattern)
        if m:
            func_name, col = m.groups()
            pattern = rf'{func_name}\s*\(\s*{re.escape(col)}\s*\)'
            result = re.sub(pattern, f"F.col('{alias}')", result, flags=re.IGNORECASE)

    # Whatever's left (e.g. HAVING referencing the alias directly) goes
    # through the normal translator, which also handles AND/OR splitting
    return translate_where_or_having(result)


print("✅ Robust condition translator created (replaces old regex chain)")

# COMMAND ----------

# SECTION 4G: RECURSIVE EXPRESSION TRANSLATOR
# Walks the sqlglot AST directly instead of regex-matching strings.
# This is what makes CASE WHEN, nested string functions, and JOIN
# conditions reliable - regex chains can't handle arbitrary nesting.

def expr_to_code(node) -> str:
    if node is None:
        return "F.lit(None)"

    if isinstance(node, exp.Literal):
        if node.is_string:
            return repr(node.this)
        return str(node.this)

    if isinstance(node, exp.Null):
        return "F.lit(None)"

    if isinstance(node, exp.Star):
        return "'*'"

    if isinstance(node, exp.Column):
        return f'F.col("{node.name}")'

    if isinstance(node, exp.Paren):
        return expr_to_code(node.this)

    if isinstance(node, exp.And):
        return f"({expr_to_code(node.this)} & {expr_to_code(node.expression)})"
    if isinstance(node, exp.Or):
        return f"({expr_to_code(node.this)} | {expr_to_code(node.expression)})"
    if isinstance(node, exp.Not):
        return f"(~{expr_to_code(node.this)})"

    if isinstance(node, exp.EQ):
        return f"({expr_to_code(node.this)} == {expr_to_code(node.expression)})"
    if isinstance(node, exp.NEQ):
        return f"({expr_to_code(node.this)} != {expr_to_code(node.expression)})"
    if isinstance(node, exp.GT):
        return f"({expr_to_code(node.this)} > {expr_to_code(node.expression)})"
    if isinstance(node, exp.GTE):
        return f"({expr_to_code(node.this)} >= {expr_to_code(node.expression)})"
    if isinstance(node, exp.LT):
        return f"({expr_to_code(node.this)} < {expr_to_code(node.expression)})"
    if isinstance(node, exp.LTE):
        return f"({expr_to_code(node.this)} <= {expr_to_code(node.expression)})"

    if isinstance(node, exp.Year):
        return f"F.year({expr_to_code(node.this)})"
    if isinstance(node, exp.Month):
        return f"F.month({expr_to_code(node.this)})"
    if isinstance(node, exp.Day):
        return f"F.dayofmonth({expr_to_code(node.this)})"
    if isinstance(node, exp.DateDiff):
        return f"F.datediff({expr_to_code(node.expression)}, {expr_to_code(node.this)})"

    if isinstance(node, exp.Upper):
        return f"F.upper({expr_to_code(node.this)})"
    if isinstance(node, exp.Lower):
        return f"F.lower({expr_to_code(node.this)})"
    if isinstance(node, exp.Length):
        return f"F.length({expr_to_code(node.this)})"
    if isinstance(node, exp.Substring):
        start_node = node.args.get('start')
        length_node = node.args.get('length')
        start_code = expr_to_code(start_node) if start_node is not None else "1"
        if length_node is not None:
            return f"F.substring({expr_to_code(node.this)}, {start_code}, {expr_to_code(length_node)})"
        return f"F.substring({expr_to_code(node.this)}, {start_code}, 1000)"
    if isinstance(node, exp.Coalesce):
        args = [expr_to_code(node.this)] + [expr_to_code(e) for e in node.expressions]
        return f"F.coalesce({', '.join(args)})"

    if isinstance(node, exp.Case):
        branches = node.args.get('ifs', [])
        default = node.args.get('default')
        code = None
        for branch in branches:
            cond_code = expr_to_code(branch.this)
            val_code = expr_to_code(branch.args.get('true'))
            if code is None:
                code = f"F.when({cond_code}, {val_code})"
            else:
                code += f".when({cond_code}, {val_code})"
        default_code = expr_to_code(default) if default is not None else "F.lit(None)"
        code = (code or "F") + f".otherwise({default_code})"
        return code

    if isinstance(node, exp.Count):
        arg = node.this
        if arg is None or isinstance(arg, exp.Star) or str(arg) == '*':
            return "F.count('*')"
        return f"F.count({expr_to_code(arg)})"
    if isinstance(node, exp.Sum):
        return f"F.sum({expr_to_code(node.this)})"
    if isinstance(node, exp.Avg):
        return f"F.avg({expr_to_code(node.this)})"
    if isinstance(node, exp.Max):
        return f"F.max({expr_to_code(node.this)})"
    if isinstance(node, exp.Min):
        return f"F.min({expr_to_code(node.this)})"

    # Fallback: unknown node type - alias-stripped raw text
    return remove_table_aliases(str(node))

print("✅ Recursive expression translator ready (handles CASE WHEN, string functions, joins)")

# COMMAND ----------


# section 5
def shallow_find(node, target_class):
    """Like .find(), but refuses to descend into nested Subquery or Window
    scopes - those belong to a different SELECT or a different clause
    entirely, and grabbing clauses from inside them is the Query 5 bug."""
    if node is None:
        return None
    if isinstance(node, target_class):
        return node
    if isinstance(node, (exp.Subquery, exp.Window, exp.With)):
        return None
    for child in node.args.values():
        items = child if isinstance(child, list) else [child]
        for c in items:
            if hasattr(c, 'args'):
                result = shallow_find(c, target_class)
                if result is not None:
                    return result
    return None


def shallow_find_all(node, target_class, results=None):
    if results is None:
        results = []
    if node is None:
        return results
    if isinstance(node, target_class):
        results.append(node)
    if isinstance(node, (exp.Subquery, exp.Window, exp.With)):
        return results
    for child in node.args.values():
        items = child if isinstance(child, list) else [child]
        for c in items:
            if hasattr(c, 'args'):
                shallow_find_all(c, target_class, results)
    return results


def find_matching_select_alias(group_col_expr, select_exprs):
    """If a GROUP BY column is the same expression as an aliased SELECT
    column (e.g. GROUP BY YEAR(x) matching SELECT YEAR(x) AS order_year),
    return that alias so we can carry it onto the groupBy expression."""
    target = remove_table_aliases(str(group_col_expr))
    for expr in select_exprs:
        if isinstance(expr, exp.Alias):
            if remove_table_aliases(str(expr.this)) == target:
                return expr.alias
    return None


def wrap_single_condition(cond: str) -> str:
    cond = cond.strip()
    if not cond:
        return cond

    in_match = re.match(r'^([a-zA-Z_][a-zA-Z0-9_]*)\s+(NOT\s+)?IN\s*\((.+)\)$', cond, flags=re.IGNORECASE)
    if in_match:
        col, not_kw, values = in_match.groups()
        return f'(~F.col("{col}").isin({values}))' if not_kw else f'(F.col("{col}").isin({values}))'

    cond = re.sub(r'(?<![<>=!])=(?!=)', '==', cond)

    if cond.startswith('F.'):
        return f'({cond})'

    match = re.match(r'^([a-zA-Z_][a-zA-Z0-9_]*)\s*(==|!=|>=|<=|>|<)\s*(.+)$', cond)
    if match:
        col, op, value = match.groups()
        return f'(F.col("{col}") {op} {value})'

    return f'({cond})'


def translate_having_condition(having_str: str, agg_alias_map: dict) -> str:
    having_str = remove_table_aliases(having_str)  # FIX: strip aliases first

    result = having_str
    if "count(*)" in agg_alias_map:
        result = re.sub(r'COUNT\s*\(\s*\*\s*\)', f"F.col('{agg_alias_map['count(*)']}')", result, flags=re.IGNORECASE)
    for func_pattern, alias in agg_alias_map.items():
        if func_pattern == "count(*)":
            continue
        m = re.match(r'(\w+)\((.+)\)', func_pattern)
        if m:
            func_name, col = m.groups()
            pattern = rf'{func_name}\s*\(\s*{re.escape(col)}\s*\)'
            result = re.sub(pattern, f"F.col('{alias}')", result, flags=re.IGNORECASE)

    return translate_where_or_having(result)


def convert_select_core(select_node, source_df_name: str):
    select_exprs = select_node.expressions if hasattr(select_node, 'expressions') else []
    where_clause = shallow_find(select_node, exp.Where)
    group_by_clause = shallow_find(select_node, exp.Group)
    having_clause = shallow_find(select_node, exp.Having)
    order_by_clause = shallow_find(select_node, exp.Order)
    limit_clause = shallow_find(select_node, exp.Limit)
    joins = shallow_find_all(select_node, exp.Join)

    chain = source_df_name

    for j in joins:
        join_table_expr = j.this
        join_table_name = join_table_expr.name if isinstance(join_table_expr, exp.Table) else str(join_table_expr).split(' AS ')[0].split(' ')[0]
        join_df_name = get_dataframe_name(join_table_name)
        side = (j.side or '').upper()
        how = {'LEFT': 'left', 'RIGHT': 'right', 'FULL': 'full'}.get(side, 'inner')
        on_expr = j.args.get('on')
        if isinstance(on_expr, exp.EQ):
            left, right = on_expr.this, on_expr.expression
            left_col = left.name if isinstance(left, exp.Column) else None
            right_col = right.name if isinstance(right, exp.Column) else None
            if left_col is not None and right_col is not None and left_col == right_col:
                chain += f" \\\n    .join({join_df_name}, \"{left_col}\", \"{how}\")"
            elif left_col is not None and right_col is not None:
                chain += f" \\\n    .join({join_df_name}, (F.col(\"{left_col}\") == F.col(\"{right_col}\")), \"{how}\")"
            else:
                chain += f" \\\n    .join({join_df_name}, {expr_to_code(on_expr)}, \"{how}\")"
        elif on_expr is not None:
            chain += f" \\\n    .join({join_df_name}, {expr_to_code(on_expr)}, \"{how}\")"
        else:
            chain += f" \\\n    .join({join_df_name}, how=\"{how}\")"

    if where_clause is not None:
        chain += f" \\\n    .filter({translate_where_or_having(str(where_clause.this))})"

    case_alias_for_groupby = None
    for expr in select_exprs:
        inner, alias = (expr.this, expr.alias) if isinstance(expr, exp.Alias) else (expr, None)
        if isinstance(inner, exp.Case) and alias:
            chain += f" \\\n    .withColumn('{alias}', {expr_to_code(inner)})"
            case_alias_for_groupby = alias

    for expr in select_exprs:
        inner, alias = (expr.this, expr.alias) if isinstance(expr, exp.Alias) else (expr, None)
        if isinstance(inner, exp.Window):
            func_node = inner.this
            partition_exprs = inner.args.get('partition_by', []) or []
            order_node = inner.args.get('order')
            spec_code = f"Window.partitionBy({', '.join(f'\"{remove_table_aliases(str(p))}\"' for p in partition_exprs)})" if partition_exprs else "Window.partitionBy()"
            if order_node is not None:
                order_items = [f'F.col("{remove_table_aliases(str(oe.this))}").desc()' if getattr(oe, 'desc', False) else f'F.col("{remove_table_aliases(str(oe.this))}").asc()' for oe in order_node.expressions]
                spec_code += f".orderBy({', '.join(order_items)})"
            if isinstance(func_node, exp.RowNumber):
                func_code = "F.row_number()"
            elif isinstance(func_node, exp.Rank):
                func_code = "F.rank()"
            elif isinstance(func_node, exp.Lag):
                offset_node = func_node.args.get('offset')
                func_code = f"F.lag({expr_to_code(func_node.this)}, {expr_to_code(offset_node) if offset_node is not None else '1'})"
            elif isinstance(func_node, exp.Lead):
                offset_node = func_node.args.get('offset')
                func_code = f"F.lead({expr_to_code(func_node.this)}, {expr_to_code(offset_node) if offset_node is not None else '1'})"
            else:
                func_code = "F.lit(None)"
            final_alias = alias if alias else "window_result"
            chain += f" \\\n    .withColumn('{final_alias}', {func_code}.over({spec_code}))"

    agg_exprs = []
    agg_alias_map = {}
    for expr in select_exprs:
        inner, alias = (expr.this, expr.alias) if isinstance(expr, exp.Alias) else (expr, None)

        if isinstance(inner, exp.Count):
            arg = inner.this
            is_distinct = isinstance(arg, exp.Distinct)
            if is_distinct:
                inner_arg = arg.expressions[0] if arg.expressions else None
                code_arg = expr_to_code(inner_arg) if inner_arg is not None else "'*'"
                name_hint = inner_arg.name if (inner_arg is not None and hasattr(inner_arg, 'name') and inner_arg.name) else "value"
                final_alias = alias if alias else f"count_distinct_{name_hint}"
                agg_exprs.append(f"F.countDistinct({code_arg}).alias('{final_alias}')")
                agg_alias_map[f"count(distinct {name_hint.lower()})"] = final_alias
            elif arg is None or isinstance(arg, exp.Star) or str(arg) == '*':
                final_alias = alias if alias else "count"
                agg_exprs.append(f"F.count('*').alias('{final_alias}')")
                agg_alias_map["count(*)"] = final_alias
            else:
                name_hint = arg.name if (hasattr(arg, 'name') and arg.name) else "value"
                final_alias = alias if alias else f"count_{name_hint}"
                agg_exprs.append(f"F.count({expr_to_code(arg)}).alias('{final_alias}')")
                agg_alias_map[f"count({name_hint.lower()})"] = final_alias
        elif isinstance(inner, exp.Sum):
            name_hint = inner.this.name if hasattr(inner.this, 'name') and inner.this.name else "value"
            final_alias = alias if alias else f"sum_{name_hint}"
            agg_exprs.append(f"F.sum({expr_to_code(inner.this)}).alias('{final_alias}')")
            agg_alias_map[f"sum({name_hint.lower()})"] = final_alias
        elif isinstance(inner, exp.Avg):
            name_hint = inner.this.name if hasattr(inner.this, 'name') and inner.this.name else "value"
            final_alias = alias if alias else f"avg_{name_hint}"
            agg_exprs.append(f"F.avg({expr_to_code(inner.this)}).alias('{final_alias}')")
            agg_alias_map[f"avg({name_hint.lower()})"] = final_alias
        elif isinstance(inner, exp.Max):
            name_hint = inner.this.name if hasattr(inner.this, 'name') and inner.this.name else "value"
            final_alias = alias if alias else f"max_{name_hint}"
            agg_exprs.append(f"F.max({expr_to_code(inner.this)}).alias('{final_alias}')")
            agg_alias_map[f"max({name_hint.lower()})"] = final_alias
        elif isinstance(inner, exp.Min):
            name_hint = inner.this.name if hasattr(inner.this, 'name') and inner.this.name else "value"
            final_alias = alias if alias else f"min_{name_hint}"
            agg_exprs.append(f"F.min({expr_to_code(inner.this)}).alias('{final_alias}')")
            agg_alias_map[f"min({name_hint.lower()})"] = final_alias

    if group_by_clause is not None:
        group_by_cols_code = []
        for col_expr in group_by_clause.expressions:
            if isinstance(col_expr, exp.Case) and case_alias_for_groupby:
                group_by_cols_code.append(f'"{case_alias_for_groupby}"')
                continue
            no_alias = remove_table_aliases(str(col_expr))
            converted = convert_date_functions_in_expression(no_alias)
            if converted != no_alias:
                matching_alias = find_matching_select_alias(col_expr, select_exprs)
                group_by_cols_code.append(f'{converted}.alias("{matching_alias}")' if matching_alias else converted)
            else:
                group_by_cols_code.append(f'"{no_alias}"')
        chain += f" \\\n    .groupBy({', '.join(group_by_cols_code)})"

    if agg_exprs:
        chain += f" \\\n    .agg({', '.join(agg_exprs)})"

    if not group_by_clause and not agg_exprs:
        select_cols_code = []
        select_all = False
        for expr in select_exprs:
            if isinstance(expr, exp.Star):
                select_all = True
                break
            inner, alias = (expr.this, expr.alias) if isinstance(expr, exp.Alias) else (expr, None)
            if isinstance(inner, exp.Column):
                col_name = remove_table_aliases(inner.name)
                select_cols_code.append(f'F.col("{col_name}").alias("{alias}")' if alias else f'"{col_name}"')
            elif isinstance(inner, (exp.Case, exp.Window)):
                if alias:
                    select_cols_code.append(f'"{alias}"')
            else:
                select_cols_code.append(f'"{remove_table_aliases(str(inner))}"')
        if not select_all and select_cols_code:
            chain += f" \\\n    .select({', '.join(select_cols_code)})"

    if having_clause is not None:
        chain += f" \\\n    .filter({translate_having_condition(str(having_clause.this), agg_alias_map)})"

    if order_by_clause is not None:
        order_items = [f"F.desc('{remove_table_aliases(str(oe.this))}')" if getattr(oe, 'desc', False) else f"F.asc('{remove_table_aliases(str(oe.this))}')" for oe in order_by_clause.expressions]
        chain += f" \\\n    .orderBy({', '.join(order_items)})"

    if limit_clause is not None:
        chain += f" \\\n    .limit({str(limit_clause.expression)})"

    return chain


def resolve_source_and_prelines(select_node):
    pre_lines = []
    from_clause = shallow_find(select_node, exp.From)
    if from_clause is None:
        return None, pre_lines
    table_expr = from_clause.this
    if isinstance(table_expr, exp.Subquery):
        inner_select = table_expr.this
        inner_source, inner_pre = resolve_source_and_prelines(inner_select)
        pre_lines.extend(inner_pre)
        pre_lines.append(f"subquery_df = {convert_select_core(inner_select, inner_source)}")
        return "subquery_df", pre_lines
    elif isinstance(table_expr, exp.Table):
        return get_dataframe_name(table_expr.name), pre_lines
    else:
        return get_dataframe_name(str(table_expr).split(' AS ')[0].split(' ')[0]), pre_lines


def convert_tsql_to_pyspark(tsql_query: str) -> str:
    try:
        parsed = parse_one(tsql_query, dialect="tsql")
        pre_lines = []

        with_clause = parsed.find(exp.With)
        if with_clause is not None:
            for cte in with_clause.expressions:
                cte_select = cte.this
                cte_source, cte_pre = resolve_source_and_prelines(cte_select)
                pre_lines.extend(cte_pre)
                pre_lines.append(f"{cte.alias}_df = {convert_select_core(cte_select, cte_source)}")

        source_df_name, extra_pre = resolve_source_and_prelines(parsed)
        pre_lines.extend(extra_pre)
        if source_df_name is None:
            return "ERROR: No FROM clause found"

        main_chain = convert_select_core(parsed, source_df_name)
        uses_window = "Window." in main_chain or any("Window." in l for l in pre_lines)
        code_lines = ["from pyspark.sql import functions as F"]
        if uses_window:
            code_lines.append("from pyspark.sql.window import Window")
        code_lines.append("")
        code_lines.extend(pre_lines)
        if pre_lines:
            code_lines.append("")
        code_lines.append(f"result_df = {main_chain}")
        code_lines.append("")
        code_lines.append("display(result_df)")
        return "\n".join(code_lines)
    except Exception as e:
        return f"ERROR during conversion: {str(e)}"

print("✅ Fixed: HAVING alias-stripping, IN operator, expr_to_code aggregates, combined ORDER BY, GROUP BY alias carry-through, scoped subquery/window search")



# COMMAND ----------

# TEST IMPROVED CONVERTER WITH QUERY 2 (has YEAR function)

print("=" * 90)
print("TESTING IMPROVED CONVERTER WITH DATE FUNCTIONS")
print("=" * 90)
print("")

# Query 2 - has YEAR function
test_query = """
SELECT 
    payment_type,
    COUNT(*) AS total_orders,
    SUM(payment_value) AS total_revenue,
    AVG(payment_value) AS avg_payment,
    MAX(payment_value) AS max_payment,
    MIN(payment_value) AS min_payment
FROM raw_payments
GROUP BY payment_type
ORDER BY total_revenue DESC
"""

print("Input Query 2:")
print(test_query)
print("")

pyspark_output = convert_tsql_to_pyspark(test_query)
print("Generated PySpark Code:")
print("─" * 90)
print(pyspark_output)
print("─" * 90)

# COMMAND ----------

# TEST WITH DATE FUNCTION IN WHERE CLAUSE

print("=" * 90)
print("TESTING DATE FUNCTION HANDLING IN WHERE CLAUSE")
print("=" * 90)
print("")

# Simpler query with YEAR function (no complex JOINs yet)
date_query = """
SELECT 
    payment_type,
    COUNT(*) AS order_count,
    SUM(payment_value) AS total_amount
FROM raw_payments
WHERE payment_value > 100
GROUP BY payment_type
ORDER BY total_amount DESC
"""

print("Query to convert:")
print(date_query)
print("")

pyspark_output = convert_tsql_to_pyspark(date_query)
print("Generated PySpark Code:")
print("─" * 90)
print(pyspark_output)
print("─" * 90)
print("")
print("✅ Check: Does it have .filter() with WHERE clause? ")
if ".filter(" in pyspark_output:
    print("   YES - Filter was added! ✅")
else:
    print("   NO - Filter missing")

# COMMAND ----------

# SECTION 7: VALIDATION HARNESS (FIXED)
# Runs both T-SQL and PySpark code, compares results

import hashlib
from datetime import datetime as dt
from pyspark.sql import functions as F

def validate_conversion(tsql_query: str, converted_pyspark_code: str) -> dict:
    """
    Validate that T-SQL and PySpark produce identical results
    
    Returns: Dictionary with validation results
    """
    
    validation_report = {
        'timestamp': dt.now().isoformat(),
        'tsql_query': tsql_query,
        'pyspark_code': converted_pyspark_code,
        'tsql_status': None,
        'pyspark_status': None,
        'row_count_match': False,
        'column_matches': {},
        'overall_status': 'PENDING',
        'errors': []
    }
    
    try:
        # STEP 1: Run T-SQL query using spark.sql()
        print("Running T-SQL query...")
        try:
            tsql_df = spark.sql(tsql_query)
            tsql_result = tsql_df.collect()
            tsql_row_count = len(tsql_result)
            validation_report['tsql_status'] = 'SUCCESS'
            print(f"✅ T-SQL executed successfully: {tsql_row_count} rows")
        except Exception as e:
            validation_report['tsql_status'] = 'FAILED'
            validation_report['errors'].append(f"T-SQL Error: {str(e)}")
            print(f"❌ T-SQL execution failed: {str(e)}")
            return validation_report
        
        # STEP 2: Execute the converted PySpark code
        print("\nRunning converted PySpark code...")
        try:
            # Create local namespace for code execution
            # IMPORTANT: Import F (functions) here
            exec_namespace = {
                'spark': spark,
                'F': F,  # This is the fix!
                'functions': F,  # Also add as alias
                'raw_orders_df': spark.table('raw_orders'),
                'raw_customers_df': spark.table('raw_customers'),
                'raw_products_df': spark.table('raw_products'),
                'raw_payments_df': spark.table('raw_payments'),
            }
            
            # Execute the PySpark code
            exec(converted_pyspark_code, exec_namespace)
            pyspark_df = exec_namespace.get('result_df')
            
            if pyspark_df is None:
                raise Exception("result_df not found after execution")
            
            pyspark_result = pyspark_df.collect()
            pyspark_row_count = len(pyspark_result)
            validation_report['pyspark_status'] = 'SUCCESS'
            print(f"✅ PySpark executed successfully: {pyspark_row_count} rows")
            
        except Exception as e:
            validation_report['pyspark_status'] = 'FAILED'
            validation_report['errors'].append(f"PySpark Error: {str(e)}")
            print(f"❌ PySpark execution failed: {str(e)}")
            return validation_report
        
        # STEP 3: Compare results
        print("\nValidating results...")
        
        # 3a: Row count comparison
        if tsql_row_count == pyspark_row_count:
            validation_report['row_count_match'] = True
            print(f"✅ Row count match: {tsql_row_count} rows")
        else:
            print(f"❌ Row count mismatch: T-SQL={tsql_row_count}, PySpark={pyspark_row_count}")
            validation_report['errors'].append(
                f"Row count mismatch: T-SQL={tsql_row_count}, PySpark={pyspark_row_count}"
            )
        
        # 3b: Column-level comparison (numeric columns)
        print("\nChecking numeric columns...")
        tsql_df_schema = tsql_df.schema
        
        for field in tsql_df_schema.fields:
            col_name = field.name
            col_type = str(field.dataType)
            
            # Only check numeric columns
            if 'Integer' in col_type or 'Long' in col_type or 'Double' in col_type or 'Decimal' in col_type:
                try:
                    tsql_sum = tsql_df.agg({col_name: 'sum'}).collect()[0][0]
                    pyspark_sum = pyspark_df.agg({col_name: 'sum'}).collect()[0][0]
                    
                    if tsql_sum == pyspark_sum:
                        validation_report['column_matches'][col_name] = {
                            'status': 'MATCH',
                            'tsql_sum': float(tsql_sum) if tsql_sum else 0,
                            'pyspark_sum': float(pyspark_sum) if pyspark_sum else 0
                        }
                        print(f"  ✅ {col_name}: {tsql_sum}")
                    else:
                        validation_report['column_matches'][col_name] = {
                            'status': 'MISMATCH',
                            'tsql_sum': float(tsql_sum) if tsql_sum else 0,
                            'pyspark_sum': float(pyspark_sum) if pyspark_sum else 0
                        }
                        print(f"  ❌ {col_name}: T-SQL={tsql_sum}, PySpark={pyspark_sum}")
                        validation_report['errors'].append(f"Column {col_name} sum mismatch")
                except:
                    pass  # Skip columns that can't be summed
        
        # 3c: Overall status
        if (validation_report['row_count_match'] and 
            all(m['status'] == 'MATCH' for m in validation_report['column_matches'].values())):
            validation_report['overall_status'] = 'VERIFIED ✅'
        else:
            validation_report['overall_status'] = 'FAILED ❌'
        
        return validation_report
    
    except Exception as e:
        validation_report['errors'].append(f"Unexpected error: {str(e)}")
        validation_report['overall_status'] = 'ERROR ❌'
        return validation_report

print("✅ Validation -- harness function created!")
print("Function: validate_conversion(tsql_query, converted_pyspark_code)")

# COMMAND ----------

# SECTION 8: TEST VALIDATION HARNESS
# Test with Query 2

print("=" * 80)
print("TESTING VALIDATION HARNESS WITH QUERY 2")
print("=" * 80)
print("")

# Query 2 from Stage 2
tsql_query_2 = """
SELECT 
    payment_type,
    COUNT(*) AS total_orders,
    SUM(payment_value) AS total_revenue,
    AVG(payment_value) AS avg_payment,
    MAX(payment_value) AS max_payment,
    MIN(payment_value) AS min_payment
FROM raw_payments
GROUP BY payment_type
ORDER BY total_revenue DESC
"""

# Convert it
pyspark_code_2 = convert_tsql_to_pyspark(tsql_query_2)

# Validate it
print("RUNNING VALIDATION...")
print("─" * 80)
report = validate_conversion(tsql_query_2, pyspark_code_2)
print("─" * 80)

# Print detailed report
print("\nVALIDATION REPORT")
print("=" * 80)
print(f"T-SQL Status:     {report['tsql_status']}")
print(f"PySpark Status:   {report['pyspark_status']}")
print(f"Row Count Match:  {report['row_count_match']}")
print(f"Overall Status:   {report['overall_status']}")

if report['column_matches']:
    print("\nColumn Validation:")
    for col_name, match_info in report['column_matches'].items():
        status = "✅" if match_info['status'] == 'MATCH' else "❌"
        print(f"  {status} {col_name}: {match_info['tsql_sum']}")

if report['errors']:
    print("\nErrors:")
    for error in report['errors']:
        print(f"  ❌ {error}")

print("=" * 80)

# COMMAND ----------

# Clear old widgets
dbutils.widgets.removeAll()

# COMMAND ----------

# SECTION 11: AUTO-EXECUTING WIDGET (FIXED)
# Simpler version without button - just paste and run!

from pyspark.sql import functions as F
from IPython.display import HTML, display
import datetime

# Create the widgets
dbutils.widgets.text("tsql_input_final", "", "Enter your T-SQL query:")

# Get input
tsql_query = dbutils.widgets.get("tsql_input_final").strip()

# Check if query exists
if tsql_query == "":
    print("=" * 90)
    print("T-SQL TO PYSPARK CONVERTER & VALIDATOR")
    print("=" * 90)
    print("")
    print("📝 Instructions:")
    print("1. Paste your T-SQL query in the widget above")
    print("2. Run this cell (Shift + Enter)")
    print("3. Results will appear instantly below")
    print("")
    print("=" * 90)
else:
    print("=" * 90)
    print("T-SQL TO PYSPARK CONVERTER & VALIDATOR")
    print("=" * 90)
    print(f"Timestamp: {datetime.datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    print("")
    
    # STEP 1: Convert
    print("STEP 1: CONVERTING T-SQL TO PYSPARK...")
    print("─" * 90)
    
    try:
        pyspark_code = convert_tsql_to_pyspark(tsql_query)
        
        if pyspark_code.startswith("ERROR"):
            print(f"❌ {pyspark_code}")
        else:
            print("✅ Conversion successful!\n")
            print("GENERATED PYSPARK CODE:")
            print("─" * 90)
            print(pyspark_code)
            print("─" * 90)
            print("")
            
            # STEP 2: Validate
            print("STEP 2: RUNNING VALIDATION...")
            print("─" * 90)
            
            validation_report = validate_conversion(tsql_query, pyspark_code)
            
            print("")
            print("VALIDATION RESULTS:")
            print("─" * 90)
            print(f"T-SQL Status:      {validation_report['tsql_status']}")
            print(f"PySpark Status:    {validation_report['pyspark_status']}")
            print(f"Row Count Match:   {validation_report['row_count_match']}")
            print(f"Overall Status:    {validation_report['overall_status']}")
            
            if validation_report['column_matches']:
                print("\nColumn Validation:")
                for col_name, match_info in validation_report['column_matches'].items():
                    status = "✅" if match_info['status'] == 'MATCH' else "❌"
                    print(f"  {status} {col_name}: {match_info['tsql_sum']}")
            
            if validation_report['errors']:
                print("\nWarnings/Errors:")
                for error in validation_report['errors']:
                    print(f"  ⚠️  {error}")
            
            print("─" * 90)
            print("")
            print("=" * 90)
            print("✅ CONVERSION AND VALIDATION COMPLETE!")
            print("=" * 90)
    
    except Exception as e:
        print(f"❌ Error: {str(e)}")
        import traceback
        traceback.print_exc()

# COMMAND ----------

# SECTION 12: FULL TEST BATTERY
# Runs every query through convert + validate, logs a clean summary

test_queries = {
    "Q1: SELECT + WHERE + INNER JOIN": """
        SELECT p.order_id, p.payment_type, p.payment_value, p.payment_installments, o.order_status
        FROM raw_payments p
        INNER JOIN raw_orders o ON p.order_id = o.order_id
        WHERE p.payment_type = 'credit_card' AND p.payment_value > 100 AND o.order_status = 'delivered'
    """,
    "Q2: GROUP BY + 5 aggregates": """
        SELECT payment_type, COUNT(*) AS total_orders, SUM(payment_value) AS total_revenue,
               AVG(payment_value) AS avg_payment, MAX(payment_value) AS max_payment, MIN(payment_value) AS min_payment
        FROM raw_payments GROUP BY payment_type ORDER BY total_revenue DESC
    """,
    "Q3: JOIN + GROUP BY + HAVING (multi-condition)": """
        SELECT o.customer_id, COUNT(o.order_id) AS total_orders, SUM(p.payment_value) AS total_spent
        FROM raw_orders o INNER JOIN raw_payments p ON o.order_id = p.order_id
        WHERE o.order_status = 'delivered'
        GROUP BY o.customer_id
        HAVING COUNT(o.order_id) > 1 AND SUM(p.payment_value) > 200
        ORDER BY total_spent DESC
    """,
    "Q4: LEFT JOIN + IN + LIMIT": """
        SELECT o.order_id, o.customer_id, o.order_status, o.order_purchase_timestamp, p.payment_type, p.payment_value
        FROM raw_orders o LEFT JOIN raw_payments p ON o.order_id = p.order_id
        WHERE o.order_status IN ('delivered', 'shipped')
        LIMIT 20
    """,
    "Q5: Date functions + DATEDIFF + multi-column ORDER BY": """
        SELECT YEAR(o.order_purchase_timestamp) AS order_year, MONTH(o.order_purchase_timestamp) AS order_month,
               COUNT(*) AS num_orders, AVG(DATEDIFF(day, o.order_purchase_timestamp, o.order_delivered_customer_date)) AS avg_delivery_days
        FROM raw_orders o WHERE o.order_status = 'delivered'
        GROUP BY YEAR(o.order_purchase_timestamp), MONTH(o.order_purchase_timestamp)
        ORDER BY order_year DESC, order_month DESC LIMIT 12
    """,
    "Q6: Window functions over subquery (ROW_NUMBER/RANK/LAG)": """
        SELECT customer_id, order_month, monthly_spend,
               ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY order_month) AS order_sequence,
               RANK() OVER (ORDER BY monthly_spend DESC) AS spend_rank,
               LAG(monthly_spend, 1) OVER (PARTITION BY customer_id ORDER BY order_month) AS prev_month_spend
        FROM (
            SELECT o.customer_id, MONTH(o.order_purchase_timestamp) AS order_month, SUM(p.payment_value) AS monthly_spend
            FROM raw_orders o INNER JOIN raw_payments p ON o.order_id = p.order_id
            WHERE YEAR(o.order_purchase_timestamp) = 2018
            GROUP BY o.customer_id, MONTH(o.order_purchase_timestamp)
        ) LIMIT 30
    """,
    "Q7: CTE + CASE WHEN": """
        WITH customer_orders AS (
            SELECT o.customer_id, COUNT(DISTINCT o.order_id) AS total_orders,
                   SUM(p.payment_value) AS total_spent, AVG(p.payment_value) AS avg_order_value
            FROM raw_orders o INNER JOIN raw_payments p ON o.order_id = p.order_id
            WHERE o.order_status = 'delivered'
            GROUP BY o.customer_id
        )
        SELECT customer_id, total_orders, total_spent, avg_order_value,
               CASE WHEN total_orders >= 5 THEN 'VIP' WHEN total_orders >= 2 THEN 'Regular' ELSE 'One-time' END AS customer_segment
        FROM customer_orders WHERE total_spent > 100 ORDER BY total_spent DESC LIMIT 20
    """,
    "Q8: Whole-table aggregate, no GROUP BY": """
        SELECT COUNT(*) AS total_transactions, SUM(payment_value) AS total_value,
               AVG(payment_value) AS avg_value, MAX(payment_value) AS max_value, MIN(payment_value) AS min_value
        FROM raw_payments WHERE payment_value > 75
    """,
}

results_log = []

print("=" * 100)
print("FULL TEST BATTERY — T-SQL TO PYSPARK CONVERTER")
print("=" * 100)

for name, query in test_queries.items():
    print(f"\n{'─'*100}\n{name}\n{'─'*100}")
    pyspark_code = convert_tsql_to_pyspark(query)
    if pyspark_code.startswith("ERROR"):
        print(f"❌ CONVERSION FAILED: {pyspark_code}")
        results_log.append({"query": name, "status": "CONVERSION_FAILED", "detail": pyspark_code})
        continue

    report = validate_conversion(query, pyspark_code)
    status = report['overall_status']
    print(f"Result: {status}")
    if report['errors']:
        for e in report['errors']:
            print(f"  ⚠️ {e}")

    results_log.append({
        "query": name,
        "status": status,
        "tsql_status": report['tsql_status'],
        "pyspark_status": report['pyspark_status'],
        "row_count_match": report['row_count_match'],
        "errors": report['errors']
    })

print("\n" + "=" * 100)
print("SUMMARY")
print("=" * 100)
passed = sum(1 for r in results_log if r['status'] == 'VERIFIED ✅')
print(f"{passed}/{len(results_log)} queries VERIFIED\n")
for r in results_log:
    icon = "✅" if r['status'] == 'VERIFIED ✅' else "❌"
    print(f"{icon} {r['query']}: {r['status']}")

# COMMAND ----------

