## MODIFIED Requirements

### Requirement: Released relationship entries upgrade to the core cardinality
A relationship `SLAYER` entry written before this change SHALL be matched against the relationship's core content as that version fingerprinted it (`from`, `to` and the two key lists), so an entry that matched before still matches. On load, such an entry's `one_to_one` or `one_to_many` cardinality SHALL be read as the relationship's declared cardinality, on the dataset the entry declares it on, exactly as the core `cardinality` key would declare it. Such an entry declaring `many_to_many` or no cardinality SHALL be read as a relationship of its declaring dataset that the core `relationships` list does not hold (`models/semantic-model-documents` › Relationships Ossie cannot express live in the dataset's SLAYER entry). Either reading SHALL count as a change the upgrade makes. `slayer storage upgrade` SHALL store the relationship in its declared direction with the core `cardinality` key, without a cardinality in its entry, and SHALL move a many-to-many or unset relationship out of the core list. A save that edits other entities SHALL leave such a relationship's stored text as it is.

#### Scenario: A released one-to-one entry
- **WHEN** a document stored by 2.1 holds `orders_to_invoices` (`from: orders`, `to: invoices`) with a `SLAYER` entry declaring it `one_to_one` on `orders`
- **THEN** it loads as a one-to-one relationship of `orders` with no load warning about the entry, one upgrade warning names the document, and under `ossie` `invoices` reaches `orders` as well as `orders` reaches `invoices`

#### Scenario: A released flipped one-to-many entry
- **WHEN** a document stored by 2.1 holds a relationship `from: orders`, `to: customers` whose `SLAYER` entry declares it `one_to_many` on `customers`
- **THEN** it loads as a one-to-many relationship of `customers`, the stored text is unchanged, and `slayer storage upgrade` stores it as `from: customers`, `to: orders`, `cardinality: OneToMany` with its key lists swapped

#### Scenario: A released many-to-many entry
- **WHEN** a document stored by 2.1 holds a relationship between `orders` and `tags` whose `SLAYER` entry declares it `many_to_many` on `orders`
- **THEN** it loads as a many-to-many relationship of `orders`, and `slayer storage upgrade` removes it from the core `relationships` list and stores it in the `SLAYER` entry of `orders`

#### Scenario: A hand edit still makes a released entry stale
- **WHEN** the `to_columns` of that one-to-one relationship is edited by hand in the stored text
- **THEN** it loads as a many-to-one relationship from its core content alone, and `inspect` shows a load warning naming it

#### Scenario: An unrelated save keeps the stored text
- **WHEN** `edit_dataset` changes the description of another dataset of the document holding the released one-to-one entry
- **THEN** the saved text differs from the original only in that description
