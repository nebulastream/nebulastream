# Codon overlay for CPython 3.14's ipaddress (see ../README.md). Each definition replaces the one of the same name in
# the module; a class marked @__nes_patch__ replaces single methods.
#
# IPv4Network.__init__ and IPv6Network.__init__ replace the method `hosts` per object for networks of one or two
# addresses (`self.hosts = self.__iter__`, or a lambda). Compiled objects have fixed methods and fields of one type each,
# so here __init__ leaves `hosts` alone, and `hosts` tells these networks apart. The results are the same.
#
# _make_netmask keeps its results in the class variable _netmask_cache, a dict whose keys are ints or strs (`24`,
# `"24"`, `"255.255.255.0"`); a Codon dict has one key type. The cache is only a speed-up, so __init__ calls
# _nes_make_netmask, the same computation without it. It is a static method: Codon cannot yet call a classmethod in
# the __init__ of a class whose fields it infers (repro min_init_classmethod_call).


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
