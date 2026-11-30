"""Tests raft startup behavior and its edge cases."""
import sys

import pytest

from server.ray_app import raft_startup


class FakeActorAlreadyExists(Exception):
    """Provides a test double for fakeactoralreadyexists."""
    pass


class FakeRay:
    """Provides a test double for fakeray."""
    def __init__(self, existing):
        """Initialize the instance and its required state."""
        self.existing = existing
        self.exceptions = type(
            "Exceptions", (), {"ActorAlreadyExistsError": FakeActorAlreadyExists}
        )

    def get_actor(self, name, namespace=None):
        """Return actor."""
        assert name == "sdcal-test-actor"
        assert namespace == "sdcal-test"
        return self.existing


class FakeRemoteMethod:
    """Provides a test double for fakeremotemethod."""
    def __init__(self, actor):
        """Initialize the instance and its required state."""
        self.actor = actor

    def remote(self):
        """Return a reference for invoking the simulated remote method."""
        self.actor.started += 1


class FakeExistingActor:
    """Provides a test double for fakeexistingactor."""
    def __init__(self):
        """Initialize the instance and its required state."""
        self.started = 0
        self.run = FakeRemoteMethod(self)


class FakeOptions:
    """Provides a test double for fakeoptions."""
    def __init__(self, error):
        """Initialize the instance and its required state."""
        self.error = error

    def remote(self, *args):
        """Return a reference for invoking the simulated remote method."""
        raise self.error


class FakeActorClass:
    """Provides a test double for fakeactorclass."""
    def __init__(self, error):
        """Initialize the instance and its required state."""
        self.error = error

    def options(self, **kwargs):
        """Configure the simulated actor with the supplied options."""
        assert kwargs["name"] == "sdcal-test-actor"
        assert kwargs["namespace"] == "sdcal-test"
        assert kwargs["get_if_exists"] is True
        return FakeOptions(self.error)


def test_create_named_actor_attaches_after_a_creation_race(monkeypatch):
    """Verify that create named actor attaches after a creation race."""
    existing = FakeExistingActor()
    monkeypatch.setattr(raft_startup, "ray", FakeRay(existing))

    actor = raft_startup.create_named_actor(
        FakeActorClass(FakeActorAlreadyExists("already exists")),
        "arg",
        name="sdcal-test-actor",
        namespace="sdcal-test",
        start_method="run",
    )

    assert actor is existing
    assert existing.started == 1


def test_create_named_actor_does_not_hide_other_errors(monkeypatch):
    """Verify that create named actor does not hide other errors."""
    monkeypatch.setattr(
        raft_startup, "ray", FakeRay(FakeExistingActor())
    )

    with pytest.raises(RuntimeError, match="boom"):
        raft_startup.create_named_actor(
            FakeActorClass(RuntimeError("boom")),
            "arg",
            name="sdcal-test-actor",
            namespace="sdcal-test",
        )


def test_connect_ray_retries_a_transient_client_proxy_failure(monkeypatch):
    """Verify that connect ray retries a transient client proxy failure."""
    from server.cmd import sdcald

    class FakeRay:
        """Provides a test double for fakeray."""
        def __init__(self):
            """Initialize the instance and its required state."""
            self.attempts = 0

        def init(self, address=None, ignore_reinit_error=False):
            """Mark the simulated Ray runtime as initialized."""
            self.attempts += 1
            if self.attempts < 2:
                raise ConnectionAbortedError("client proxy failed")

        def is_initialized(self):
            """Return whether initialized."""
            return False

    fake = FakeRay()
    sleeps = []
    monkeypatch.setitem(sys.modules, "ray", fake)
    monkeypatch.setattr(sdcald.time, "sleep", sleeps.append)

    sdcald.connect_ray("ray://head:10001")

    assert fake.attempts == 2
    assert sleeps == [1]


def test_create_named_actor_retries_get_actor_before_fallback_creation(monkeypatch):
    """Verify that create named actor retries get actor before fallback creation."""
    class FlakyRay(FakeRay):
        """Simulates actor lookup that fails transiently before succeeding."""
        def __init__(self):
            """Initialize the instance and its required state."""
            super().__init__(FakeExistingActor())
            self.get_attempts = 0

        def get_actor(self, name, namespace=None):
            """Return actor."""
            self.get_attempts += 1
            if self.get_attempts < 2:
                raise RuntimeError("actor not registered yet")
            return self.existing

    class RaceOptions:
        """Simulates actor creation racing with another process."""
        def remote(self, *args):
            """Return a simulated actor after the creation race is resolved."""
            raise FakeActorAlreadyExists("already exists")

    class RaceActorClass:
        """Simulates an actor class that can attach after a creation race."""
        def options(self, **kwargs):
            """Configure the simulated actor with the supplied options."""
            return RaceOptions()

    fake = FlakyRay()
    monkeypatch.setattr(raft_startup, "ray", fake)
    monkeypatch.setattr(raft_startup.time, "sleep", lambda _: None)

    actor = raft_startup.create_named_actor(
        RaceActorClass(),
        name="sdcal-test-actor",
        namespace="sdcal-test",
    )

    assert actor is fake.existing
    assert fake.get_attempts == 2


def test_create_named_actor_waits_for_deferred_creation_error(monkeypatch):
    """Verify that create named actor waits for deferred creation error."""
    class DeferredRay(FakeRay):
        """Simulates Ray actor startup with deferred errors."""
        def __init__(self):
            """Initialize the instance and its required state."""
            super().__init__(FakeExistingActor())
            self.get_calls = 0

        def get(self, ref):
            """Return."""
            self.get_calls += 1
            if self.get_calls == 1:
                raise FakeActorAlreadyExists("already exists")
            return None

    existing = FakeExistingActor()

    class DeferredOptions:
        """Simulates deferred actor creation and readiness failures."""
        def remote(self, *args):
            """Return a simulated actor after deferred creation completes."""
            return existing

    class DeferredActorClass:
        """Simulates an actor class whose creation completes asynchronously."""
        def options(self, **kwargs):
            """Configure the simulated actor with the supplied options."""
            return DeferredOptions()

    fake = DeferredRay()
    fake.existing = existing
    monkeypatch.setattr(raft_startup, "ray", fake)
    monkeypatch.setattr(raft_startup.time, "sleep", lambda _: None)

    actor = raft_startup.create_named_actor(
        DeferredActorClass(),
        name="sdcal-test-actor",
        namespace="sdcal-test",
        start_method="run",
        wait_for_start=True,
    )

    assert actor is existing


def test_strict_placement_recovery_uses_existing_supervisor_targets(monkeypatch):
    """Verify that strict placement recovery uses existing supervisor targets."""
    from server.cmd import sdcald

    targets = {"n0": "resource:sdcal-node-0", "n1": "resource:sdcal-node-1"}

    class Ref:
        """Simulates a Ray object reference that becomes ready later."""
        pass

    class ExistingSupervisor:
        """Provides known replica placements for startup recovery tests."""
        class Placements:
            """Return the replica placements known to the simulated supervisor."""
            def remote(self):
                """Return the replica placements known to the simulated supervisor."""
                return Ref()

        placements = Placements()

    class FakeRay:
        """Provides a test double for fakeray."""
        def get_actor(self, name, namespace=None):
            """Return actor."""
            assert name == "sdcal-supervisor"
            assert namespace == "sdcal-test"
            return ExistingSupervisor()

        def get(self, ref, timeout=None):
            """Return."""
            assert isinstance(ref, Ref)
            assert timeout == 2.0
            return targets

    monkeypatch.setitem(sys.modules, "ray", FakeRay())

    assert sdcald._recover_strict_placements(["n0", "n1"], "sdcal-test") == targets


def test_strict_placement_recovery_fails_when_a_replica_target_is_unknown(monkeypatch):
    """Verify that strict placement recovery fails when a replica target is unknown."""
    from server.cmd import sdcald

    class FakeRay:
        """Provides a test double for fakeray."""
        def get_actor(self, name, namespace=None):
            """Return actor."""
            raise RuntimeError("actor unavailable")

    monkeypatch.setitem(sys.modules, "ray", FakeRay())

    with pytest.raises(RuntimeError, match="cannot safely recover targets"):
        sdcald._recover_strict_placements(["n0"], "sdcal-test")


def test_connect_ray_exhaustion_shuts_down_initialized_client(monkeypatch):
    """Verify that connect ray exhaustion shuts down initialized client."""
    from server.cmd import sdcald

    class FakeRay:
        """Provides a test double for fakeray."""
        def __init__(self):
            """Initialize the instance and its required state."""
            self.initialized = True
            self.shutdown_calls = 0

        def init(self, address=None, ignore_reinit_error=False):
            """Mark the simulated Ray runtime as initialized."""
            raise ConnectionAbortedError("client proxy failed")

        def is_initialized(self):
            """Return whether initialized."""
            return self.initialized

        def shutdown(self):
            """Mark the simulated Ray runtime as shut down."""
            self.shutdown_calls += 1
            self.initialized = False

    fake = FakeRay()
    monkeypatch.setitem(sys.modules, "ray", fake)
    monkeypatch.setattr(sdcald.time, "sleep", lambda _: None)

    with pytest.raises(RuntimeError, match="could not connect"):
        sdcald.connect_ray("ray://head:10001", attempts=1)

    assert fake.shutdown_calls == 1
