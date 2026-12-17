## ADDED Requirements

### Requirement: Declared names enter a derived name as written
Inside a derived name, a declared name (a dataset, relationship, field or metric) and a query alias SHALL be carried exactly as written: never sanitised, never guarded for a leading digit, and never altered by the collapsing of `_` runs. This SHALL take precedence over the sanitising that › One namer derives every name, at every depth applies to an expression's text, which SHALL keep applying to operators, literals and function names. A derived name SHALL be composed in full, folded once when it exceeds 48 characters (› Derived names fold once, at the end), and only then spelled as a reference segment: bare when the result is a regular identifier, else double-quoted with a double quote inside it written twice. Derived names over regular names SHALL equal their names before this change. Two entries whose composed names differ SHALL never share an emitted name.

#### Scenario: An aggregate over a non-regular field
- **WHEN** unaliased metrics `sum("My Orders"."Order Total")` and `sum("My Orders"."Order_Total")` are queried
- **THEN** their result keys are `"My Orders"."Order Total_sum"` and `"My Orders".Order_Total_sum`, and no error is raised

#### Scenario: A leading digit is not guarded
- **WHEN** an unaliased metric `max(orders."1st")` is queried
- **THEN** its result key is `orders."1st_max"`

#### Scenario: A formula over non-regular names
- **WHEN** an unaliased metric `sum(o."Net Amt") / sum(o."x.y")` is queried
- **THEN** its result key is `o."Net Amt_sum_x.y_sum"`

#### Scenario: A name with a quote inside
- **WHEN** an unaliased metric `count(orders."say ""hi""")` is queried
- **THEN** its result key is `orders."say ""hi""_count"`

#### Scenario: Literals keep their sanitising
- **WHEN** an unaliased metric `time_shift(sum(mart."MRR EoP"), -1, 'year')` is queried
- **THEN** its result key is `mart."time_shift_MRR EoP_sum_1_year"`

#### Scenario: A long name folds before it is quoted
- **WHEN** an unaliased metric over the field `Größe in cm` composes a name longer than 48 characters
- **THEN** its key's derived segment is the 28-character head, the 8 hex digits and the 8-character tail of the composed name, double-quoted as one segment, and carries exactly one hash

#### Scenario: Regular derived names are unchanged
- **WHEN** an unaliased metric `sum(mart.logo_churn) / sum(mart.logo_bop)` is queried
- **THEN** its result key is `mart.logo_churn_sum_logo_bop_sum`
