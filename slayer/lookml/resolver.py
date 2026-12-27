"""A LookML project read from disk and resolved as Looker resolves it: constants, each model's include closure,
refinements in include order, then ``extends``."""

from __future__ import annotations

import glob
import re
from collections.abc import Mapping
from pathlib import Path
from typing import Any

from slayer.lookml.models import LookmlExplore, LookmlModel, LookmlObject, LookmlProject, LookmlView, Notice
from slayer.lookml.parser import LookmlSyntaxError, parse_text

_CONSTANT = re.compile(r"@\{\s*(\w+)\s*\}")
#: Lists a refinement or ``extends`` appends to; every other unnamed list is replaced.
_ADDITIVE = frozenset({"filters", "links", "link", "actions", "action", "allowed_values", "bind_filters", "sorts",
                       "extends", "access_filters", "queries"})
_LKML = ".lkml"
_MODEL_SUFFIX = ".model" + _LKML
_MANIFEST = "manifest.lkml"


class _MissingProject(Exception):
    def __init__(self, name: str) -> None:
        super().__init__(name)
        self.name = name


def merged(base: dict[str, Any], over: Mapping[str, Any]) -> dict[str, Any]:
    """``over`` merged onto ``base`` as a refinement or an ``extends`` merges: a scalar replaces, a named entry merges
    by name, an additive list appends, any other list replaces."""
    out = dict(base)
    for key, value in over.items():
        old = out.get(key)
        if isinstance(old, list) and isinstance(value, list):
            if _all_named(old) and _all_named(value):
                out[key] = _merged_by_name(old, value)
            elif key in _ADDITIVE:
                out[key] = [*old, *value]
            else:
                out[key] = value
        elif isinstance(old, dict) and isinstance(value, dict):
            out[key] = merged(old, value)
        else:
            out[key] = value
    return out


def _all_named(items: list[Any]) -> bool:
    return bool(items) and all(isinstance(i, dict) and "name" in i for i in items)


def _merged_by_name(old: list[dict[str, Any]], new: list[dict[str, Any]]) -> list[dict[str, Any]]:
    out = {i["name"]: i for i in old}
    for item in new:
        out[item["name"]] = merged(out[item["name"]], item) if item["name"] in out else item
    return list(out.values())


def _substituted(value: Any, constants: Mapping[str, str]) -> Any:
    if isinstance(value, str):
        return _CONSTANT.sub(lambda m: constants.get(m.group(1), m.group(0)), value)
    if isinstance(value, list):
        return [_substituted(v, constants) for v in value]
    if isinstance(value, dict):
        return {k: _substituted(v, constants) for k, v in value.items()}
    return value


class _Project:
    """One project directory: its files, read once each, with the constants that apply to them."""

    def __init__(self, root: Path, *, label: str) -> None:
        self.root = root
        self.label = label
        self.constants: dict[str, str] = {}
        self.exports: dict[str, str] = {}
        self.overrides: dict[str, dict[str, str]] = {}

    def shown(self, path: Path) -> str:
        relative = path.relative_to(self.root).as_posix()
        return relative if not self.label else f"//{self.label}/{relative}"


class _Resolver:
    def __init__(self, root: Path, *, project_paths: Mapping[str, Path]) -> None:
        self.root = _Project(root, label="")
        self.project_paths = dict(project_paths)
        self.projects: dict[str, _Project] = {}
        self.parsed: dict[Path, dict[str, Any] | None] = {}
        self.owners: dict[Path, _Project] = {}
        self.notices: list[Notice] = []
        self._read_manifest(self.root)
        self._load_dependencies(self.root)
        for project in self.projects.values():
            self._override(project)

    # -- files -------------------------------------------------------------------------------------------------
    def _read_manifest(self, project: _Project) -> None:
        manifest = self._parse(project.root / _MANIFEST, project) if (project.root / _MANIFEST).is_file() else None
        if not manifest:
            return
        for constant in manifest.get("constants") or []:
            if isinstance(constant, dict) and "name" in constant:
                project.constants[constant["name"]] = str(constant.get("value", ""))
                project.exports[constant["name"]] = str(constant.get("export", "none"))
        project.overrides.update(_dependencies(manifest))

    def _override(self, project: _Project) -> None:
        """The constants of imported ``project`` that its importers' ``override_constant`` set, where it allows."""
        given: dict[str, str] = {}
        for importer in (*self.projects.values(), self.root):  # the root's override wins
            given.update(importer.overrides.get(project.label, {}))
        for name, value in given.items():
            if project.exports.get(name) in ("override_optional", "override_required"):
                project.constants[name] = value
            else:
                self._notice(project, f"Constant {name!r} of project {project.label!r} is not exported for "
                                      f"override, so its override_constant was not applied.")
        for name, export in project.exports.items():
            if export == "override_required" and name not in given:
                self._notice(project, f"Constant {name!r} of project {project.label!r} must be overridden, and "
                                      f"no importer overrides it; its own value is used.")

    def _notice(self, project: _Project, message: str) -> None:
        self.notices.append(Notice(severity="unconverted", category="constants",
                                   file=project.shown(project.root / _MANIFEST), message=message))

    def _parse(self, path: Path, project: _Project) -> dict[str, Any] | None:
        if path in self.parsed:
            return self.parsed[path]
        self.owners[path] = project
        try:
            raw = parse_text(path.read_text(encoding="utf-8"))
        except (LookmlSyntaxError, OSError, UnicodeDecodeError) as exc:
            self.notices.append(Notice(severity="unconverted", category="parse_error", file=project.shown(path),
                                       message=f"{project.shown(path)} was not read: {exc}"))
            raw = None
        self.parsed[path] = _substituted(raw, project.constants) if raw is not None else None
        return self.parsed[path]

    def _base(self, name: str) -> Path:
        given = self.project_paths.get(name)
        return Path(given) if given is not None else self.root.root.parent / name

    def _load(self, name: str) -> _Project:
        project = _Project(self._base(name).resolve(), label=name)
        self.projects[name] = project
        self._read_manifest(project)
        return project

    def _load_dependencies(self, importer: _Project) -> None:
        """Every project ``importer`` declares, and theirs, read before any file so each override is known."""
        for name in importer.overrides:
            if name not in self.projects and self._base(name).is_dir():
                self._load_dependencies(self._load(name))

    def _other(self, name: str) -> _Project:
        if name not in self.projects:
            if not self._base(name).is_dir():
                raise _MissingProject(name)
            self._override(self._load(name))
        return self.projects[name]

    def _matches(self, pattern: str, *, file: Path, project: _Project) -> tuple[list[Path], _Project]:
        if pattern.startswith("//"):
            name, _, rest = pattern[2:].partition("/")
            owner = self._other(name)
            base, rest = owner.root, rest
        elif pattern.startswith("/"):
            owner, base, rest = project, project.root, pattern[1:]
        else:
            owner, base, rest = project, file.parent, pattern
        prefix = glob.escape(str(base)) + "/"
        found = set(glob.glob(prefix + rest, recursive=True))
        if not rest.endswith(_LKML):
            found |= set(glob.glob(prefix + rest + _LKML, recursive=True))
        return sorted({Path(p).resolve() for p in found if p.endswith(_LKML) and Path(p).is_file()}), owner

    # -- models ------------------------------------------------------------------------------------------------
    def model(self, path: Path) -> LookmlModel | None:
        name = path.name[:-len(_MODEL_SUFFIX)]
        data = self._parse(path, self.root)
        if data is None:
            return None
        try:
            order = self._closure(path, self.root, seen=set(), model=name)
        except _MissingProject as missing:
            self.notices.append(Notice(
                severity="dropped", category="missing_project", model=name, file=self.root.shown(path),
                message=f"Model {name!r} was not imported: it includes project {missing.name!r}, which was found "
                        f"neither under --project-path {missing.name}=<dir> nor beside this project."))
            return None
        views = self._objects(order, "views", model=name)
        explores = self._objects(order, "explores", model=name)
        settings = {k: data[k] for k in ("week_start_day", "fiscal_month_offset", "case_sensitive") if k in data}
        return LookmlModel(
            name=name, file=self.root.shown(path), connection=data.get("connection"), settings=settings,
            views=[LookmlView.model_validate(o.model_dump()) for o in self._extended(views, model=name, kind="view")],
            explores=[LookmlExplore.model_validate(o.model_dump())
                      for o in self._extended(explores, model=name, kind="explore")])

    def _closure(self, path: Path, project: _Project, *, seen: set[Path], model: str) -> list[Path]:
        """The files ``path`` includes, depth first, each before the file that includes it, then ``path``."""
        if path in seen:
            return []
        seen.add(path)
        data = self._parse(path, project) or {}
        out: list[Path] = []
        for pattern in _as_list(data.get("includes")):
            if not isinstance(pattern, str):
                continue
            matches, owner = self._matches(pattern, file=path, project=project)
            outside = [m for m in matches if not m.is_relative_to(owner.root)]
            if outside:
                self.notices.append(Notice(severity="unconverted", category="include", model=model,
                                           file=project.shown(path),
                                           message=f"include {pattern!r} of {project.shown(path)} reaches outside its "
                                                   f"project; the files it matches there are not read."))
                matches = [m for m in matches if m not in outside]
            elif not matches:
                self.notices.append(Notice(severity="info", category="include", model=model,
                                           file=project.shown(path),
                                           message=f"include {pattern!r} of {project.shown(path)} matches no file."))
            for match in matches:
                out += self._closure(match, owner, seen=seen, model=model)
        return [*out, path]

    def _objects(self, order: list[Path], key: str, *, model: str) -> list[LookmlObject]:
        """Each object of ``key`` the files in ``order`` define, refined in that order."""
        base: dict[str, LookmlObject] = {}
        refinements: list[tuple[dict[str, Any], str]] = []
        for path in order:
            shown = self.owners[path].shown(path)
            for entry in (self.parsed.get(path) or {}).get(key) or []:
                if isinstance(entry, dict) and entry.get("name"):
                    self._define(entry, shown=shown, base=base, refinements=refinements, key=key, model=model)
        for entry, shown in refinements:
            name = str(entry["name"])[1:]
            target = base.get(name)
            if target is None:
                self.notices.append(Notice(severity="info", category="refinement", model=model, file=shown,
                                           **{key[:-1]: name},
                                           message=f"{shown} refines {key[:-1]} {name!r}, which the model does "
                                                   f"not include; the refinement is ignored."))
                continue
            target.data = merged(target.data, {k: v for k, v in entry.items() if k != "name"})
        return list(base.values())

    def _define(self, entry: dict[str, Any], *, shown: str, base: dict[str, LookmlObject],
                refinements: list[tuple[dict[str, Any], str]], key: str, model: str) -> None:
        """One definition or refinement of ``entry``, the first definition of a name kept."""
        name = str(entry["name"])
        if name.startswith("+"):
            refinements.append((entry, shown))
        elif name not in base:
            base[name] = LookmlObject(name=name, data={k: v for k, v in entry.items() if k != "name"}, file=shown)
        elif base[name].file != shown:
            self.notices.append(Notice(
                severity="info", category="duplicate", model=model, file=shown, **{key[:-1]: name},
                message=f"{key[:-1]} {name!r} is defined again in {shown}; the definition in {base[name].file} is "
                        f"used."))

    def _extended(self, objects: list[LookmlObject], *, model: str, kind: str) -> list[LookmlObject]:
        """``objects`` with each ``extends`` merged in, those with ``extension: required`` left out."""
        by_name = {o.name: o for o in objects}
        done: dict[str, dict[str, Any]] = {}

        def resolve(name: str, stack: tuple[str, ...]) -> dict[str, Any]:
            if name in done:
                return done[name]
            obj = by_name[name]
            acc: dict[str, Any] = {}
            for parent in _as_list(obj.get("extends")):
                if not isinstance(parent, str):
                    self.notices.append(Notice(severity="unconverted", category="extends", model=model,
                                               file=obj.file, **{kind: name},
                                               message=f"{kind} {name!r} extends {parent!r}, which names no "
                                                       f"{kind}; that extends is ignored."))
                elif parent in stack or parent == name:
                    self.notices.append(Notice(severity="unconverted", category="extends", model=model,
                                               file=obj.file, **{kind: name},
                                               message=f"{kind} {name!r} extends {parent!r} in a cycle; that "
                                                       f"extends is ignored."))
                elif parent not in by_name:
                    self.notices.append(Notice(severity="unconverted", category="extends", model=model,
                                               file=obj.file, **{kind: name},
                                               message=f"{kind} {name!r} extends {parent!r}, which the model does "
                                                       f"not include; that extends is ignored."))
                else:
                    acc = merged(acc, resolve(parent, (*stack, name)))
            own = {k: v for k, v in obj.data.items() if k not in ("extends", "extension")}
            done[name] = merged({k: v for k, v in acc.items() if k != "extension"}, own)
            return done[name]

        return [LookmlObject(name=o.name, data=resolve(o.name, ()), file=o.file) for o in objects
                if o.get("extension") != "required"]


def _dependencies(manifest: dict[str, Any]) -> dict[str, dict[str, str]]:
    """Each project a manifest's ``local_dependency`` and ``remote_dependency`` entries name, with the constants its
    ``override_constant`` entries set."""
    entries = [d for key in ("local_dependencies", "remote_dependencies", "local_dependency", "remote_dependency")
               for d in _as_list(manifest.get(key)) if isinstance(d, dict)]
    return {str(name): {str(o["name"]): str(o.get("value", "")) for o in _as_list(d.get("override_constants"))
                        if isinstance(o, dict) and "name" in o}
            for d in entries if (name := d.get("project") or d.get("name"))}


def _as_list(value: Any) -> list[Any]:
    if value is None:
        return []
    return value if isinstance(value, list) else [value]


def resolve_project(root: Path | str, *, project_paths: Mapping[str, Path] | None = None) -> LookmlProject:
    """The LookML project under ``root``, each other project it imports read from ``project_paths`` or beside it."""
    base = Path(root).resolve()
    resolver = _Resolver(base, project_paths=project_paths or {})
    files = sorted(p for p in base.rglob("*" + _LKML) if p.is_file())
    models = [m for path in files if path.name.endswith(_MODEL_SUFFIX)
              if (m := resolver.model(path.resolve())) is not None]
    return LookmlProject(root=str(base), models=models, notices=resolver.notices, lookml_files=len(files))
