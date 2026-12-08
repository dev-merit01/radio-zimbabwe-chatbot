from django.db import models


class StationSlug:
    """Preserve the station slug attribute used by workers and older clients."""

    def __init__(self, field):
        self.field = field

    def __get__(self, instance, owner=None):
        if instance is None:
            return self
        return getattr(instance, self.field.attname)

    def __set__(self, instance, value):
        setattr(instance, self.field.attname, getattr(value, "pk", value))


class StationForeignKey(models.ForeignKey):
    """A real FK with both .station and .station_id exposing the permanent slug."""
    forward_related_accessor_class = StationSlug

    def set_cached_value(self, instance, value):
        # select_related() normally caches a model instance. This field deliberately
        # exposes the raw slug even on joined rows, including when Django saves them.
        pass
