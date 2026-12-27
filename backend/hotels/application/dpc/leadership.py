"""Ownership of a role through an etcd lease."""

import threading
from contextlib import suppress
from functools import lru_cache

import httpx

from ...config import settings
from ...infrastructure.errors import DependencyUnavailable
from ...infrastructure.etcd import Etcd


def _key(role: str) -> str:
    return f"/roles/{role}"


@lru_cache(maxsize=1)
def _reader() -> Etcd:
    return Etcd(settings.etcd_url)


def get_owner(role: str) -> tuple[str, int] | None:
    try:
        return _reader().get(_key(role))
    except httpx.HTTPError as exc:
        raise DependencyUnavailable("etcd") from exc


class Leadership:
    """While `held`, a background thread renews the lease three times per TTL.

    The generation is the create_revision of the key: etcd increases revisions with every change,
    so each new owner gets a greater one. `held` is only a hint for the owner itself: after a pause
    it is outdated until the next renewal, therefore the resource checks the generation again.
    """

    def __init__(self, role: str, owner: str) -> None:
        self._etcd = Etcd(settings.etcd_url)
        self._key = _key(role)
        self._owner = owner
        self._lost = threading.Event()
        self._lost.set()
        self._lease = ""
        self.generation = 0

    @property
    def held(self) -> bool:
        return not self._lost.is_set()

    def try_acquire(self) -> bool:
        if self._etcd.get(self._key):  # only a read while the role is taken; `create` decides the race
            return False
        lease = self._etcd.grant(settings.lease_ttl_s)
        generation = self._etcd.create(self._key, self._owner, lease)
        if generation is None:
            self._etcd.revoke(lease)
            return False

        self._lease, self.generation = lease, generation
        self._lost = threading.Event()
        threading.Thread(target=self._renew, args=(lease, self._lost), daemon=True).start()
        return True

    def release(self) -> None:
        """A clean stop gives the role away at once instead of waiting for the TTL."""
        if self.held:
            self._lost.set()
            with suppress(httpx.HTTPError):
                self._etcd.revoke(self._lease)

    def _renew(self, lease: str, lost: threading.Event) -> None:
        etcd = Etcd(settings.etcd_url, timeout_s=settings.lease_ttl_s / 3)
        while not lost.wait(settings.lease_ttl_s / 3):
            try:
                if not etcd.keepalive(lease):
                    lost.set()
            except httpx.HTTPError:
                lost.set()  # the state of the lease is unknown: stop writing and compete again
