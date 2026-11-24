# Codon overlay for CPython 3.14's ipaddress (see ../README.md). Each definition replaces the one of the same name in
# the module; a class marked @__nes_patch__ replaces single methods.
#
# IPv4Network.__init__ and IPv6Network.__init__ replace the method `hosts` per object for networks of one or two
# addresses (`self.hosts = self.__iter__`, or a lambda). Compiled objects have fixed methods and fields of one type each,
# so here __init__ leaves `hosts` alone, and `hosts` tells these networks apart. The results are the same.
#
# _make_netmask keeps its results in the class variable _netmask_cache, a dict whose keys are ints or strs (`24`,
# `"24"`, `"255.255.255.0"`); a Codon dict has one key type. The cache is only a speed-up, so __init__ calls
# _nes_make_netmask, the same computation without it, as a static method.
#
# _IPAddressBase._split_addr_prefix rebinds its parameter from a str to the list that _split_optional_netmask returns,
# and returns that list in one branch and a tuple in another. A compiled variable and a compiled function result have
# one type each, so for a str the overlay keeps the list in its own variable and returns a (str, str) tuple: the prefix
# length as a str, which _nes_make_netmask parses as the original does for "1.2.3.0/24".
#
# IPv6 values have 128 bits, and a Codon int has 64: 2**128 - 1 (_ALL_ONES) wraps to -1, so every IPv6 address was "too
# large", and the IPv6 networks of _IPv6Constants raised at import. Here IPv6Address works for values below 2**63, which
# fit into an int, and raises OverflowError for larger ones (_ip_int_from_string builds the value as a UInt[128] to tell).
# IPv6Network (and IPv6Interface) raise OverflowError: their netmasks need 128 bits. _IPv6Constants holds no networks;
# the is_* properties of IPv6Address compute their result directly. All addresses below 2**63 are in ::/65, so the
# result is exact: in the reserved network ::/8, private only for :: and ::1, and in no multicast, link-local or
# site-local network. _nes_check_ipv6 validates IPv6 text as IPv6Address does, without the value (urllib.parse).


@__nes_patch__
class _IPAddressBase:
    @classmethod
    def _split_addr_prefix(cls, address):
        # a packed address or integer
        if isinstance(address, (bytes, int)):
            return address, cls.max_prefixlen

        # Constructing from a tuple (addr, [mask])
        if isinstance(address, tuple):
            if len(address) > 1:
                return address
            return address[0], cls.max_prefixlen

        parts = _split_optional_netmask(address)
        if len(parts) > 1:
            return parts[0], parts[1]
        return parts[0], str(cls.max_prefixlen)


@__nes_patch__
class IPv4Network:
    def __init__(self, address, strict=True):
        addr, mask = self._split_addr_prefix(address)

        self.network_address = IPv4Address(addr)
        self.netmask, self._prefixlen = IPv4Network._nes_make_netmask(mask)
        packed = int(self.network_address)
        if packed & int(self.netmask) != packed:
            if strict:
                raise ValueError('%s has host bits set' % self)
            else:
                self.network_address = IPv4Address(packed &
                                                   int(self.netmask))

    def hosts(self):
        network = int(self.network_address)
        broadcast = int(self.broadcast_address)
        if self._prefixlen == (self.max_prefixlen - 1):
            first, last = network, broadcast + 1
        elif self._prefixlen == self.max_prefixlen:
            first, last = network, network + 1
        else:
            first, last = network + 1, broadcast
        for x in range(first, last):
            yield self._address_class(x)

    @staticmethod
    def _nes_make_netmask(arg):
        if isinstance(arg, int):
            prefixlen = arg
            if not (0 <= prefixlen <= IPv4Network.max_prefixlen):
                IPv4Network._report_invalid_netmask(prefixlen)
        else:
            try:
                # Check for a netmask in prefix length form
                prefixlen = IPv4Network._prefix_from_prefix_string(arg)
            except NetmaskValueError:
                # Check for a netmask or hostmask in dotted-quad form.
                # This may raise NetmaskValueError.
                prefixlen = IPv4Network._prefix_from_ip_string(arg)
        netmask = IPv4Address(IPv4Network._ip_int_from_prefix(prefixlen))
        return netmask, prefixlen


@__nes_patch__
class IPv6Network:
    def __init__(self, address, strict=True):
        raise OverflowError("an IPv6 network needs 128-bit integers, and a Codon int has 64 bits")
        addr, mask = self._split_addr_prefix(address)

        self.network_address = IPv6Address(addr)
        self.netmask, self._prefixlen = IPv6Network._nes_make_netmask(mask)
        packed = int(self.network_address)
        if packed & int(self.netmask) != packed:
            if strict:
                raise ValueError('%s has host bits set' % self)
            else:
                self.network_address = IPv6Address(packed &
                                                   int(self.netmask))

    def hosts(self):
        network = int(self.network_address)
        broadcast = int(self.broadcast_address)
        if self._prefixlen == (self.max_prefixlen - 1):
            first, last = network, broadcast + 1
        elif self._prefixlen == self.max_prefixlen:
            first, last = network, network + 1
        else:
            first, last = network + 1, broadcast + 1
        for x in range(first, last):
            yield self._address_class(x)

    @staticmethod
    def _nes_make_netmask(arg):
        if isinstance(arg, int):
            prefixlen = arg
            if not (0 <= prefixlen <= IPv6Network.max_prefixlen):
                IPv6Network._report_invalid_netmask(prefixlen)
        else:
            prefixlen = IPv6Network._prefix_from_prefix_string(arg)
        netmask = IPv6Address(IPv6Network._ip_int_from_prefix(prefixlen))
        return netmask, prefixlen


# IPv6Address._scope_id is None or a str. Codon infers the field types of a class from each constructor call, so
# IPv6Address(int) (None) and IPv6Address(str) (a str) were two different classes, and IPv6Network assigns both to one
# field. Here _scope_id is Optional[str] in both, and _split_scope_id returns it as one.
@__nes_patch__
class _BaseV6:
    @staticmethod
    def _split_scope_id(ip_str):
        addr, sep, scope = ip_str.partition('%')
        scope_id: Optional[str] = None
        if sep:
            if not scope or '%' in scope:
                raise AddressValueError('Invalid IPv6 address: "%r"' % ip_str)
            scope_id = scope
        return addr, scope_id

    @classmethod
    def _ip_int_from_string(cls, ip_str):
        if not ip_str:
            raise AddressValueError('Address cannot be empty')
        if len(ip_str) > 45:
            shorten = ip_str
            if len(shorten) > 100:
                shorten = f'{ip_str[:45]}({len(ip_str)-90} chars elided){ip_str[-45:]}'
            raise AddressValueError(f"At most 45 characters expected in "
                                    f"{shorten!r}")

        # An IPv6 address needs at least 2 colons (3 parts).
        _min_parts = 3
        # An IPv6 address can't have more than 8 colons (9 parts).
        _max_parts = cls._HEXTET_COUNT + 1
        parts = ip_str.split(':', maxsplit=_max_parts)
        if len(parts) < _min_parts:
            msg = "At least %d parts expected in %r" % (_min_parts, ip_str)
            raise AddressValueError(msg)

        # If the address has an IPv4-style suffix, convert it to hexadecimal.
        if '.' in parts[-1]:
            try:
                ipv4_int = IPv4Address(parts.pop())._ip
            except AddressValueError as exc:
                raise AddressValueError("%s in %r" % (exc, ip_str)) from None
            parts.append('%x' % ((ipv4_int >> 16) & 0xFFFF))
            parts.append('%x' % (ipv4_int & 0xFFFF))

        if len(parts) > _max_parts:
            msg = "At most %d colons permitted in %r" % (_max_parts-1, ip_str)
            raise AddressValueError(msg)

        skip_index = None
        for i in range(1, len(parts) - 1):
            if not parts[i]:
                if skip_index is not None:
                    msg = "At most one '::' permitted in %r" % ip_str
                    raise AddressValueError(msg)
                skip_index = i

        if skip_index is not None:
            parts_hi = skip_index
            parts_lo = len(parts) - skip_index - 1
            if not parts[0]:
                parts_hi -= 1
                if parts_hi:
                    msg = "Leading ':' only permitted as part of '::' in %r"
                    raise AddressValueError(msg % ip_str)  # ^: requires ^::
            if not parts[-1]:
                parts_lo -= 1
                if parts_lo:
                    msg = "Trailing ':' only permitted as part of '::' in %r"
                    raise AddressValueError(msg % ip_str)  # :$ requires ::$
            parts_skipped = cls._HEXTET_COUNT - (parts_hi + parts_lo)
            if parts_skipped < 1:
                msg = "Expected at most %d other parts with '::' in %r"
                raise AddressValueError(msg % (cls._HEXTET_COUNT-1, ip_str))
        else:
            if len(parts) != cls._HEXTET_COUNT:
                msg = "Exactly %d parts expected without '::' in %r"
                raise AddressValueError(msg % (cls._HEXTET_COUNT, ip_str))
            if not parts[0]:
                msg = "Leading ':' only permitted as part of '::' in %r"
                raise AddressValueError(msg % ip_str)  # ^: requires ^::
            if not parts[-1]:
                msg = "Trailing ':' only permitted as part of '::' in %r"
                raise AddressValueError(msg % ip_str)  # :$ requires ::$
            parts_hi = len(parts)
            parts_lo = 0
            parts_skipped = 0

        ip_int = UInt[128](0)
        try:
            for i in range(parts_hi):
                ip_int = (ip_int << UInt[128](16)) | UInt[128](cls._parse_hextet(parts[i]))
            ip_int = ip_int << UInt[128](16 * parts_skipped)
            for i in range(-parts_lo, 0):
                ip_int = (ip_int << UInt[128](16)) | UInt[128](cls._parse_hextet(parts[i]))
        except ValueError as exc:
            raise AddressValueError("%s in %r" % (exc, ip_str)) from None
        if ip_int >> UInt[128](63) != UInt[128](0):
            raise OverflowError("the IPv6 address %r needs more than the 63 bits of a Codon int" % ip_str)
        return int(ip_int)

    @classmethod
    def _string_from_ip_int(cls, ip_int):
        if ip_int < 0:
            raise ValueError('IPv6 address is too large')
        hex_str = '%032x' % ip_int
        hextets = ['%x' % int(hex_str[x:x+4], 16) for x in range(0, 32, 4)]
        hextets = cls._compress_hextets(hextets)
        return ':'.join(hextets)


@__nes_patch__
class IPv6Address:
    def __init__(self, address):
        no_scope: Optional[str] = None
        # Efficient constructor from integer.
        if isinstance(address, int):
            # Each non-negative Codon int is below 2**128.
            if address < 0:
                raise AddressValueError("%d (< 0) is not permitted as an IPv6 address" % address)
            self._ip = address
            self._scope_id = no_scope
            return

        # Constructing from a packed address
        if isinstance(address, bytes):
            self._check_packed_address(address, 16)
            self._ip = int.from_bytes(address, 'big')
            self._scope_id = no_scope
            return

        # Assume input argument to be string or any object representation
        # which converts into a formatted IP string.
        addr_str = str(address)
        if '/' in addr_str:
            raise AddressValueError(f"Unexpected '/' in {address!r}")
        addr_str, self._scope_id = self._split_scope_id(addr_str)

        self._ip = self._ip_int_from_string(addr_str)

    @property
    def is_multicast(self):
        ipv4_mapped = self.ipv4_mapped
        if ipv4_mapped is not None:
            return ipv4_mapped.is_multicast
        return False

    @property
    def is_reserved(self):
        ipv4_mapped = self.ipv4_mapped
        if ipv4_mapped is not None:
            return ipv4_mapped.is_reserved
        return True

    @property
    def is_link_local(self):
        ipv4_mapped = self.ipv4_mapped
        if ipv4_mapped is not None:
            return ipv4_mapped.is_link_local
        return False

    @property
    def is_site_local(self):
        return False

    @property
    def is_private(self):
        ipv4_mapped = self.ipv4_mapped
        if ipv4_mapped is not None:
            return ipv4_mapped.is_private
        return self._ip == 0 or self._ip == 1


class _IPv6Constants:
    pass


def _nes_check_ipv6(address):
    """Raises AddressValueError unless address is valid IPv6 text (with an optional scope id), as IPv6Address(address)
    does, without the 128-bit value."""
    if '/' in address:
        raise AddressValueError(f"Unexpected '/' in {address!r}")
    addr, scope_id = _BaseV6._split_scope_id(address)
    try:
        IPv6Address._ip_int_from_string(addr)
    except OverflowError:
        pass
