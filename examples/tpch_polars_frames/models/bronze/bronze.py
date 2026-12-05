"""Bronze: untouched copies of the TPC-H tables, with the original column names.

A model never reads itself, so each parameter binds the source table of the same name.
"""

from pipeloom import ModelContext, model


@model
def orders(ctx: ModelContext, orders):
    return orders


@model
def lineitem(ctx: ModelContext, lineitem):
    return lineitem


@model
def customer(ctx: ModelContext, customer):
    return customer


@model
def nation(ctx: ModelContext, nation):
    return nation


@model
def region(ctx: ModelContext, region):
    return region
