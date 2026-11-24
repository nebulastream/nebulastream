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


@__nes_patch__
class IPv6Address:
    def __init__(self, address):
        no_scope: Optional[str] = None
        # Efficient constructor from integer.
        if isinstance(address, int):
            self._check_int_address(address)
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
