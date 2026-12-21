"""ActorPack - A wrapper for ActorPack files"""

import json
import os
import re
import sys
from collections import defaultdict
from typing import Optional

import yaml
import yaml_include

from graphsenselib.tagpack import TagPackFileError, UniqueKeyLoader, ValidationError
from graphsenselib.tagpack.tagpack import check_text_field, log_text_warnings
from graphsenselib.tagpack.utils import (
    apply_to_dict_field,
    get_secondlevel_domain,
    normalize_id,
    strip_empty,
    try_parse_date,
)
import logging

logger = logging.getLogger(__name__)
LBL_BLACKLIST = re.compile(r"[@_!#$%^*<>?\|}{~:;]")


def _safe_json_parse(text: str):
    """Parse JSON string, returning None on decode error."""
    try:
        return json.loads(text)
    except json.JSONDecodeError:
        return None


def _get_aliases_from_context(actor) -> list:
    """Extract aliases from actor's context field."""
    context_raw = actor.all_fields.get("context")
    if not context_raw:
        return []
    if isinstance(context_raw, dict):
        context = context_raw
    elif isinstance(context_raw, str):
        context = _safe_json_parse(context_raw)
        if not isinstance(context, dict):
            return []
    else:
        return []
    return context.get("aliases", [])


class ActorPack(object):
    """Represents an ActorPack"""

    def __init__(self, uri, contents, schema, taxonomies):
        self.uri = uri
        self.contents = contents
        self.schema = schema
        self.taxonomies = taxonomies
        self._unique_actors = []
        self._duplicates = []
        self._resolve_mapping = {}

        # the yaml parser does not deal with string quoted dates.
        # so '2022-10-1' is not interpreted as a date. This line fixes this.
        apply_to_dict_field(self.contents, "lastmod", try_parse_date, fail=False)

    def load_from_file(uri, pathname, schema, taxonomies, header_dir=None):
        # Resolution order matches TagPack.load_from_file: explicit
        # header_dir, then walk-up to the tagpack repo root, then
        # None (pyyaml-include's CWD-relative default, preserved for
        # backwards compatibility).
        from graphsenselib.tagpack.tagpack import find_pack_root

        include_base = header_dir or find_pack_root(pathname)
        yaml.add_constructor(
            "!include",
            yaml_include.Constructor(base_dir=include_base),
            UniqueKeyLoader,
        )

        if not os.path.isfile(pathname):
            sys.exit("This program requires {} to be a file".format(pathname))
        with open(pathname, "r", encoding="utf-8") as f:
            contents = yaml.load(f, UniqueKeyLoader)

        if "header" in contents.keys():
            for k, v in contents["header"].items():
                contents[k] = v
            contents.pop("header")
        return ActorPack(uri, contents, schema, taxonomies)

    @property
    def all_header_fields(self):
        """Returns all ActorPack header fields, including generic actor fields"""
        try:
            return {k: v for k, v in self.contents.items()}  # noqa: C416
        except AttributeError:
            raise TagPackFileError("Cannot extract ActorPack fields")

    @property
    def header_fields(self):
        """Returns only ActorPack header fields that are defined as such"""
        try:
            return {
                k: v for k, v in self.contents.items() if k in self.schema.header_fields
            }
        except AttributeError:
            raise TagPackFileError("Cannot extract ActorPack fields")

    @property
    def actor_fields(self):
        """Returns actor fields defined in the ActorPack header"""
        try:
            return {
                k: v
                for k, v in self.contents.items()
                if k != "actors" and k in self.schema.actor_fields
            }
        except AttributeError:
            raise TagPackFileError("Cannot extract ActorPack fields")

    @property
    def actors(self):
        """Returns all actors defined in a ActorPack's body"""
        try:
            return [
                Actor.from_contents(actor, self) for actor in self.contents["actors"]
            ]
        except AttributeError:
            raise TagPackFileError("Cannot extract actors from ActorPack")

    def get_unique_actors(self):
        if self._unique_actors:
            return self._unique_actors

        seen = set()
        duplicates = []

        for actor in self.actors:
            # check if duplicate entry
            t = tuple(str(actor.all_fields.get(k)).lower() for k in ["id", "label"])
            if t in seen:
                duplicates.append(t)
            else:
                seen.add(t)
                self._unique_actors.append(actor)

        self._duplicates = duplicates
        return self._unique_actors

    def get_resolve_mapping(self) -> dict:
        """Returns a mapping of aliases to actor ids.

        Reads aliases from the 'aliases' key within the 'context' field (JSON).
        """
        if self._resolve_mapping:
            return self._resolve_mapping

        mapping = {}
        for actor in self.get_unique_actors():
            mapping[actor.identifier] = actor.identifier
            for alias in _get_aliases_from_context(actor):
                mapping[alias] = actor.identifier

        self._resolve_mapping = mapping
        return mapping

    def resolve_actor(self, identifier) -> Optional[str]:
        """Uses id and alias to map a given identifier to an actor id"""
        mapping = self.get_resolve_mapping()

        return mapping.get(identifier, None)

    def validate(self):
        """Validates an ActorPack against its schema and used taxonomies"""
        text_warnings: list = []

        # check if mandatory header fields are used by an ActorPack
        for schema_field in self.schema.mandatory_header_fields:
            if schema_field not in self.header_fields:
                msg = f"Mandatory header field {schema_field} missing"
                raise ValidationError(msg)

        # check header fields' types, taxonomy and mandatory use
        for field, value in self.all_header_fields.items():
            # check a field is defined
            if field not in self.schema.all_fields:
                raise ValidationError(f"Field {field} not allowed in header")
            # check for None values
            if value is None:
                msg = f"Value of header field {field} must not be empty (None)"
                raise ValidationError(msg)

            if field != "actors":  # checked per actor below
                check_text_field(field, value, "header", text_warnings)
            self.schema.check_type(field, value)
            self.schema.check_taxonomies(field, value, self.taxonomies)

        if len(self.actors) < 1:
            raise ValidationError("No actors found.")

        # iterate over all tags, check types, taxonomy and mandatory use
        e2 = "Mandatory tag field {} missing in {}"
        e3 = "Field {} not allowed in {}"
        e4 = "Value of body field {} must not be empty (None) in {}"
        domain_overlap = defaultdict(set)
        twitter_handle_overlap = defaultdict(set)
        github_organisation_overlap = defaultdict(set)
        coingecko_id_overlap = defaultdict(set)
        defilama_id_overlap = defaultdict(set)
        arkham_id_overlap = defaultdict(set)
        ids = defaultdict(int)
        for actor in self.get_unique_actors():
            # check if mandatory actor fields are defined
            if not isinstance(actor, Actor):
                raise ValidationError(f"Unknown actor type {type(actor)}")

            ids[actor.identifier] += 1

            for schema_field in self.schema.mandatory_actor_fields:
                if (
                    schema_field not in actor.explicit_fields
                    and schema_field not in self.actor_fields
                ):
                    raise ValidationError(e2.format(schema_field, actor))

            for field, value in actor.explicit_fields.items():
                # check whether field is defined as body field
                if field not in self.schema.actor_fields:
                    raise ValidationError(e3.format(field, actor))

                # check for None values
                if value is None:
                    raise ValidationError(e4.format(field, actor))

                check_text_field(field, value, actor, text_warnings)

                # check types and taxomomy use
                try:
                    self.schema.check_type(field, value)
                    self.schema.check_taxonomies(field, value, self.taxonomies)
                except ValidationError as e:
                    raise ValidationError(f"{e} in {actor}")

            duplicated_ids = [i for i, c in ids.items() if c > 1]
            if any(duplicated_ids):
                raise ValidationError(
                    f"Actor ids used more than once: {duplicated_ids}"
                )

            lbl = actor.all_fields["label"]
            if LBL_BLACKLIST.search(lbl):
                logger.warning(
                    f"Actor {actor.identifier}: label {lbl} contains special "
                    "characters. Please avoid."
                )

            for uri in set(actor.uris):
                if "." not in uri:
                    logger.warning(
                        f"There is no dot in uri: {uri} in actor {actor.identifier}"
                    )
                domain_overlap[get_secondlevel_domain(uri)].add(actor.identifier)

            if actor.twitter_handle:
                for handle in actor.twitter_handle.split(","):
                    twitter_handle_overlap[handle.strip().lower()].add(actor.identifier)

            if actor.github_organisation:
                for handle in actor.github_organisation.split(","):
                    github_organisation_overlap[handle.strip().lower()].add(
                        actor.identifier
                    )

            for cg_id in actor.coingecko_ids:
                coingecko_id_overlap[cg_id.strip().lower()].add(actor.identifier)

            for dl_id in actor.defilama_ids:
                defilama_id_overlap[dl_id.strip().lower()].add(actor.identifier)

            for ark_id in actor.arkham_ids:
                arkham_id_overlap[ark_id.strip().lower()].add(actor.identifier)

        unique_actors = self.get_unique_actors()
        missing_mappings = []
        global_aliases = []
        for actor in unique_actors:
            normalized_id = normalize_id(actor.identifier)
            aliases = _get_aliases_from_context(actor)
            global_aliases.extend(aliases)

            if normalized_id != actor.identifier and normalized_id not in aliases:
                missing_mappings.append((actor.identifier, normalized_id))

        if missing_mappings:
            error_message = (
                "For the following actor ids, the normalized id must either replace the original id "
                "or be added to the aliases: \n"
                + "\n".join(
                    f"'{orig}' normalized to '{norm}'"
                    for orig, norm in missing_mappings
                )
            )
            raise ValidationError(error_message)

        actor_ids = {actor.identifier for actor in unique_actors}
        collision = actor_ids & set(global_aliases)
        if collision:
            raise ValidationError(
                f"Collision detected: Actor ids and aliases share the following values: {collision}"
            )

        for actor in unique_actors:
            same, related = set(actor.same_as), set(actor.related_actors)
            if actor.identifier in same | related:
                raise ValidationError(
                    f"Actor {actor.identifier} lists itself in same_as/related_actors"
                )
            if same & related:
                raise ValidationError(
                    f"Actor {actor.identifier}: {sorted(same & related)} in both "
                    "same_as and related_actors"
                )
            parent = actor.sub_service_of
            if parent == actor.identifier:
                raise ValidationError(
                    f"Actor {actor.identifier} is sub_service_of itself"
                )
            hosts = set(actor.nested_in)
            if actor.identifier in hosts:
                raise ValidationError(f"Actor {actor.identifier} is nested_in itself")
            if parent is not None and parent in hosts:
                raise ValidationError(
                    f"Actor {actor.identifier}: {parent} is both sub_service_of "
                    "and nested_in"
                )
            unknown = (
                same | related | hosts | ({parent} if parent else set())
            ) - actor_ids
            if unknown:
                # may be defined in another actorpack
                logger.warning(
                    f"Actor {actor.identifier} refers to actors not in this "
                    f"pack: {sorted(unknown)}"
                )

        parent_of = {
            actor.identifier: actor.sub_service_of
            for actor in unique_actors
            if actor.sub_service_of
        }
        for child in parent_of:
            seen, node = {child}, parent_of[child]
            while node in parent_of:
                if node in seen:
                    raise ValidationError(
                        f"Actor {child}: sub_service_of forms a cycle "
                        f"({' -> '.join(sorted(seen))})"
                    )
                seen.add(node)
                node = parent_of[node]

        # Overlaps between actors declared as the same organisation, or as a
        # service and its sub-service, are expected (a rebrand keeps its
        # domain, a sub-service shares its parent's): no merge hint.
        same_pairs = {
            frozenset((actor.identifier, other))
            for actor in unique_actors
            for other in actor.same_as
        } | {frozenset(p) for p in parent_of.items()}

        def merge_hint(actors) -> bool:
            actors = sorted(actors)
            return len(actors) > 1 and not all(
                frozenset((a, b)) in same_pairs
                for i, a in enumerate(actors)
                for b in actors[i + 1 :]
            )

        whitelist_domains = [
            "x.com",
            "github.com",
            "walletexplorer.com",
            "wikipedia.org",
        ]

        for domain, actors in domain_overlap.items():
            if domain in whitelist_domains:
                continue
            if merge_hint(actors):
                logger.warning(
                    f"Actors share the same domain {domain}: {actors}. Please consider merging them"
                )

        for twitter_handle, actors in twitter_handle_overlap.items():
            if merge_hint(actors):
                logger.warning(
                    "These actors share the same twitter_handle "
                    f" {twitter_handle}: {actors}. Consider Merge?"
                )

        for cg_id, actors in coingecko_id_overlap.items():
            if merge_hint(actors):
                logger.warning(
                    f"Actors share the same coingecko_id {cg_id}: {actors}. "
                    "Please consider merging them"
                )

        for dl_id, actors in defilama_id_overlap.items():
            if merge_hint(actors):
                logger.warning(
                    f"Actors share the same defilama_id {dl_id}: {actors}. "
                    "Please consider merging them"
                )

        for ark_id, actors in arkham_id_overlap.items():
            # also between same_as actors: a shared id matches none of them
            if len(actors) > 1:
                logger.warning(
                    f"Actors share the same arkham_id {ark_id}: {actors}. "
                    "Please keep it on one of them"
                )

        log_text_warnings(f"[{self.uri}] " if self.uri else "", text_warnings)

        if self._duplicates:
            msg = (
                f"{len(self._duplicates)} duplicate(s) found, starting "
                f"with {self._duplicates[0]}\n"
            )
            raise ValidationError(msg)
        return True

    def to_json(self):
        """Returns a JSON representation of an ActorPack's header"""
        actorpack = {}
        for k, v in self.header_fields.items():
            if k != "actors":
                actorpack[k] = v
        return json.dumps(actorpack, indent=4, sort_keys=True, default=str)

    def __str__(self):
        """Returns a string serialization of the entire ActorPack"""
        return str(self.contents)


class Actor(object):
    """An actor"""

    def __init__(self, contents, actorpack):
        self.contents = contents
        self.actorpack = actorpack

        # This allows the context in the yaml file to be written in either
        # normal yaml syntax which is now converted to a json string
        # of directly as json string.
        if isinstance(self.contents.get("context", None), dict):
            apply_to_dict_field(
                self.contents,
                "context",
                lambda c: json.dumps(c, default=str),
                fail=True,
            )

    @staticmethod
    def from_contents(contents, actorpack):
        return Actor(contents, actorpack)

    @property
    def explicit_fields(self):
        """Return only explicitly defined actor fields"""
        return {k: v for k, v in self.contents.items()}  # noqa: C416

    @property
    def all_fields(self):
        """Return all actor fields (explicit and generic)"""
        return {
            **self.actorpack.actor_fields,
            **self.explicit_fields,
        }

    @property
    def context(self):
        if "context" in self.contents and self.contents["context"]:
            return json.loads(self.contents["context"])
        else:
            return {}

    @property
    def uris(self):
        c = self.context
        return strip_empty([self.contents.get("uri", None)] + c.get("uris", []))

    @property
    def twitter_handle(self):
        return self.context.get("twitter_handle", None)

    @property
    def github_organisation(self):
        return self.context.get("github_organisation", None)

    @property
    def coingecko_ids(self):
        return self.context.get("coingecko_ids", []) or []

    @property
    def defilama_ids(self):
        return self.context.get("defilama_ids", []) or []

    @property
    def arkham_ids(self):
        return self.context.get("arkham_ids", []) or []

    @property
    def same_as(self):
        """Actors that are the same organisation (rebrand, duplicate)."""
        return self.context.get("same_as", []) or []

    @property
    def related_actors(self):
        """Distinct actors that legitimately tag the same addresses."""
        return self.context.get("related_actors", []) or []

    @property
    def sub_service_of(self):
        """The actor this one belongs to, as a product or division of the same
        organisation (e.g. an exchange's mining pool), or None."""
        return self.context.get("sub_service_of") or None

    @property
    def nested_in(self):
        """Actors whose addresses or accounts this one runs on, as a separate
        organisation (e.g. an exchange using a custodian, a service using an
        exchange's accounts)."""
        return self.context.get("nested_in", []) or []

    @property
    def identifier(self):
        return self.contents.get("id", None)

    def to_json(self):
        """Returns a JSON serialization of all actor fields"""
        actor = self.all_fields
        return json.dumps(actor, indent=4, sort_keys=True, default=str)

    def __str__(self):
        """ "Returns a string serialization of an Actor"""
        return str(self.all_fields)
