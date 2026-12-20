"""Reflected scalar operations shared by Vector semantics and physical backends."""


def _reverse_add(y, x):
    return x + y


def _reverse_sub(y, x):
    return x - y


def _reverse_truediv(y, x):
    return x / y


def _reverse_floordiv(y, x):
    return x // y


def _reverse_mod(y, x):
    return x % y


def _reverse_pow(y, x):
    return x ** y
