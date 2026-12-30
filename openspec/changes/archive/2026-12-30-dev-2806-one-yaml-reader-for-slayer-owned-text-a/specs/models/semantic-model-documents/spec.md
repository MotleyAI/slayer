## ADDED Requirements

### Requirement: A mapping key always reads as a string
Every YAML text SLayer owns SHALL read an untagged plain scalar mapping key as its own text, at any depth. That covers stored documents and datasets, query-backed datasets, the CLI's dataset and metrics files, datasource configs, the datasource priority file, memory front matter and legacy memory rows. A quoted key SHALL read as its text, and the `<<` merge key SHALL keep its merge meaning. A key carrying an explicit non-string tag SHALL make the text unreadable, with the error naming the key's line. Duplicate-key detection SHALL compare keys under this rule. Mapping values SHALL keep YAML 1.1 typing. Text that holds the same data SHALL load equal whether it is stored as YAML or as JSON. Inside a vendor payload this deliberately diverges from upstream Ossie's PyYAML loader; every Ossie-level key is a schema property, so core content reads the same under both.

#### Scenario: A composite with a bare `on:` from a CLI file
- **WHEN** `slayer datasets create` reads a file declaring a composite dataset whose member reads `{dataset: profiles, on: {id: id}}`
- **THEN** the dataset is saved, and its member's join reads `id = id`

#### Scenario: A hand-edited stored composite with a bare `on:`
- **WHEN** a stored dataset file in a YAML store is edited by hand so that a composite member reads `on: {id: customer_id}`
- **THEN** `get_dataset` returns the dataset with that member's join

#### Scenario: A joined relation with a bare `on:` in a query-backed dataset
- **WHEN** a stored query-backed dataset's population joins `{type: inner, dataset: customers, alias: c, on: "o.customer_id = c.id"}`
- **THEN** the dataset loads, and its population joins `customers` on `o.customer_id = c.id`

#### Scenario: A joined relation with a bare `on:` in a memory's query
- **WHEN** a stored memory's front matter attaches a query whose population joins a relation with a bare `on:` key
- **THEN** the memory loads with that query's join condition intact

#### Scenario: A binding for a field named `no`
- **WHEN** a document binds `{no: order_no}` and is saved and loaded again
- **THEN** the loaded binding maps `no` to `order_no`

#### Scenario: YAML and SQLite forms of one document
- **WHEN** one document containing the keys `on`, `no`, `2024` and `null` is saved to a YAML store and to a SQLite store
- **THEN** loading it from each store yields equal data, with all four keys as strings

#### Scenario: A bare and a quoted `on` in one mapping
- **WHEN** a document's mapping holds both `on:` and `'on':`
- **THEN** the document is refused as repeating the key `on`, naming both lines

#### Scenario: `on` and `true` in one mapping
- **WHEN** a document's mapping holds both `on:` and `true:`
- **THEN** it loads with two distinct keys, `on` and `true`

#### Scenario: A datasource config that repeats a key
- **WHEN** a YAML store's datasource config holds both `host:` and `'host':`
- **THEN** the datasource is treated as an unreadable config, as invalid YAML is

#### Scenario: A key with an explicit non-string tag
- **WHEN** a document's mapping holds the key `!!int 1`
- **THEN** the document is refused as unreadable, the error naming the key's line and saying that a mapping key must be a string

#### Scenario: A merge key still merges
- **WHEN** a document's mapping holds `<<: *base`
- **THEN** the mapping holds `base`'s keys, as before

#### Scenario: A value keeps YAML 1.1 typing
- **WHEN** a document's mapping holds `flag: on`
- **THEN** `flag` reads as `true`

### Requirement: SLayer quotes a key a YAML 1.1 reader would retype
Every YAML text SLayer writes SHALL quote any mapping key whose plain spelling a YAML 1.1 reader would read as something other than that string. A key the text already quotes SHALL stay quoted.

#### Scenario: An edit adding the key `on`
- **WHEN** an edit adds the key `on` to a stored document
- **THEN** the stored text writes the key quoted, and a plain YAML 1.1 reader reads it as the string `on`

#### Scenario: A new document holding the key `no`
- **WHEN** SLayer writes a new stored document holding the key `no`
- **THEN** the stored text writes the key quoted

### Requirement: An edit sees what a load reads
An edit of YAML text SLayer owns SHALL act on exactly the data a load of that text yields, keys and values alike, including when the same text is edited repeatedly. Keys and lines the edit does not change SHALL keep their text.

#### Scenario: A value an edit reads
- **WHEN** an edit reads the value of `flag: on` in a document
- **THEN** it sees `true`

#### Scenario: An edit leaves untouched keys as written
- **WHEN** only the `description` of a document holding the keys `2024:` and `null:` is edited
- **THEN** the lines holding `2024:` and `null:` are unchanged, and the reloaded document differs from the original only in `description`

#### Scenario: Consecutive edits of one text
- **WHEN** a document holding the keys `on`, `2024` and `null`, the value `flag: on` and a `<<` merge is edited twice in a row
- **THEN** the second edit sees exactly what a load of the first edit's result yields, and no key is added twice
