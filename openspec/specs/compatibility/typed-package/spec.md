# compatibility/typed-package Specification

## Purpose
Lets the type checkers of projects that depend on SLayer read its annotations instead of treating it as an untyped
package: every build of the distribution ships the PEP 561 typing marker and says so in its metadata.

## Requirements

### Requirement: Every build of the distribution ships the PEP 561 typing marker
The wheel and the sdist built from the source tree with the publish workflow's build command SHALL each contain the
file `slayer/py.typed`, and that file SHALL be empty. The wheel's metadata SHALL carry the trove classifier
`Typing :: Typed`.

#### Scenario: The wheel carries the empty marker
- **WHEN** the wheel is built from the source tree
- **THEN** it contains `slayer/py.typed`, and the file is empty

#### Scenario: The sdist carries the empty marker
- **WHEN** the sdist is built from the source tree
- **THEN** it contains `slayer/py.typed` under its top-level directory, and the file is empty

#### Scenario: The wheel's metadata says the package is typed
- **WHEN** the wheel is built from the source tree
- **THEN** its metadata lists the classifier `Typing :: Typed`
