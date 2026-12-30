# Codon overlay for CPython 3.14's urllib.parse (see ../../README.md). Each definition replaces the one of the same
# name in the module; a class marked @__nes_patch__ replaces single methods.
#
# _fix_result_transcoding sets the class attributes _encoded_counterpart and _decoded_counterpart of the result classes
# to other classes, and _ResultMixinStr.encode and _ResultMixinBytes.decode call the class in that attribute. A compiled
# attribute cannot hold a class. The overlay makes the function a no-op, and encode and decode of each result class
# name the counterpart class directly. The results are the same.
#
# _check_bracketed_host calls ipaddress.ip_address, which returns an IPv4Address or an IPv6Address, and checks the class
# of the result. A compiled function has one return type. The overlay does the two steps of ip_address itself, with the
# same exceptions and messages; the IPv6 step only validates the text (ipaddress._nes_check_ipv6), as a 128-bit IPv6
# value does not fit into a Codon int.
#
# quote and quote_from_bytes rebind a parameter to a value of another type (`string = string.encode(...)` makes a str
# into bytes, `safe = safe.encode(...)` the same). A compiled variable has one type. The overlay gives the new value a
# new name. The results are the same.
#
# _Quoter subclasses dict without types, so its key and value types and the type of its field safe stay unbound and
# default to NoneType. The overlay names them: bytes values (int) to quoted text (str), safe a set of byte values.


def _fix_result_transcoding():
    pass


def _check_bracketed_host(hostname):
    if hostname.startswith('v'):
        if not re.match(r"\Av[a-fA-F0-9]+\..+\z", hostname):
            raise ValueError(f"IPvFuture address is invalid")
    else:
        is_ipv4 = True
        try:
            ipaddress.IPv4Address(hostname)
        except (ipaddress.AddressValueError, ipaddress.NetmaskValueError):
            is_ipv4 = False
        if is_ipv4:
            raise ValueError(f"An IPv4 address cannot be in brackets")
        try:
            ipaddress._nes_check_ipv6(hostname)
        except (ipaddress.AddressValueError, ipaddress.NetmaskValueError):
            raise ValueError(f'{hostname!r} does not appear to be an IPv4 or IPv6 address')


@__nes_patch__
class DefragResult:
    def encode(self, encoding='ascii', errors='strict'):
        return DefragResultBytes(self.url.encode(encoding, errors), self.fragment.encode(encoding, errors))


@__nes_patch__
class DefragResultBytes:
    def decode(self, encoding='ascii', errors='strict'):
        return DefragResult(self.url.decode(encoding, errors), self.fragment.decode(encoding, errors))


@__nes_patch__
class SplitResult:
    def encode(self, encoding='ascii', errors='strict'):
        return SplitResultBytes(self.scheme.encode(encoding, errors), self.netloc.encode(encoding, errors),
                                self.path.encode(encoding, errors), self.query.encode(encoding, errors),
                                self.fragment.encode(encoding, errors))


@__nes_patch__
class SplitResultBytes:
    def decode(self, encoding='ascii', errors='strict'):
        return SplitResult(self.scheme.decode(encoding, errors), self.netloc.decode(encoding, errors),
                           self.path.decode(encoding, errors), self.query.decode(encoding, errors),
                           self.fragment.decode(encoding, errors))


@__nes_patch__
class ParseResult:
    def encode(self, encoding='ascii', errors='strict'):
        return ParseResultBytes(self.scheme.encode(encoding, errors), self.netloc.encode(encoding, errors),
                                self.path.encode(encoding, errors), self.params.encode(encoding, errors),
                                self.query.encode(encoding, errors), self.fragment.encode(encoding, errors))


@__nes_patch__
class ParseResultBytes:
    def decode(self, encoding='ascii', errors='strict'):
        return ParseResult(self.scheme.decode(encoding, errors), self.netloc.decode(encoding, errors),
                           self.path.decode(encoding, errors), self.params.decode(encoding, errors),
                           self.query.decode(encoding, errors), self.fragment.decode(encoding, errors))


class _Quoter(Dict[int, str]):
    safe: Set[int]

    def __init__(self, safe):
        self.safe = _ALWAYS_SAFE.union(safe)

    def __repr__(self):
        return f"<Quoter {dict(self)!r}>"

    def __missing__(self, b):
        # Handle a cache miss. Store quoted string in cache and return.
        res = chr(b) if b in self.safe else '%{:02X}'.format(b)
        self[b] = res
        return res


def quote(string, safe='/', encoding=None, errors=None):
    if isinstance(string, str):
        if not string:
            return string
        if encoding is None:
            encoding = 'utf-8'
        if errors is None:
            errors = 'strict'
        return quote_from_bytes(string.encode(encoding, errors), safe)
    else:
        if encoding is not None:
            raise TypeError("quote() doesn't support 'encoding' for bytes")
        if errors is not None:
            raise TypeError("quote() doesn't support 'errors' for bytes")
        return quote_from_bytes(string, safe)


def quote_from_bytes(bs, safe='/'):
    if not isinstance(bs, (bytes, bytearray)):
        raise TypeError("quote_from_bytes() expected bytes")
    if not bs:
        return ''
    if isinstance(safe, str):
        # Normalize 'safe' by converting to bytes and removing non-ASCII chars
        safe_bytes = safe.encode('ascii', 'ignore')
    else:
        # List comprehensions are faster than generator expressions.
        safe_bytes = bytes([c for c in safe if c < 128])
    if not bs.rstrip(_ALWAYS_SAFE_BYTES + safe_bytes):
        return bs.decode()
    quoter = _byte_quoter_factory(safe_bytes)
    if (bs_len := len(bs)) < 200_000:
        return ''.join(map(quoter, bs))
    else:
        # This saves memory - https://github.com/python/cpython/issues/95865
        chunk_size = math.isqrt(bs_len)
        chunks = [''.join(map(quoter, bs[i:i+chunk_size]))
                  for i in range(0, bs_len, chunk_size)]
        return ''.join(chunks)
