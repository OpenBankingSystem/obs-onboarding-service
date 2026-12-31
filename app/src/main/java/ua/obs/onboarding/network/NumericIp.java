package ua.obs.onboarding.network;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/** Numeric-only parsing. It never resolves a hostname or accepts address zones/ports. */
final class NumericIp {
    private final byte[] bytes;

    private NumericIp(byte[] bytes) {
        this.bytes = bytes;
    }

    static NumericIp parse(String value) {
        if (value == null || value.isEmpty() || value.length() > 45) {
            throw invalid();
        }
        return new NumericIp(value.indexOf(':') >= 0 ? withoutIpv4Mapping(ipv6(value)) : ipv4(value));
    }

    /** ::ffff:a.b.c.d is the IPv4 client itself, as the JDK reports it for sockets. */
    private static byte[] withoutIpv4Mapping(byte[] address) {
        for (int i = 0; i < 10; i++) {
            if (address[i] != 0) {
                return address;
            }
        }
        return address[10] == -1 && address[11] == -1 ? Arrays.copyOfRange(address, 12, 16) : address;
    }

    private static byte[] ipv4(String value) {
        String[] octets = value.split("\\.", -1);
        if (octets.length != 4) {
            throw invalid();
        }
        byte[] address = new byte[4];
        for (int i = 0; i < octets.length; i++) {
            String octet = octets[i];
            if (octet.isEmpty() || octet.length() > 3
                    || (octet.length() > 1 && octet.charAt(0) == '0')) {
                throw invalid();
            }
            int number = 0;
            for (int j = 0; j < octet.length(); j++) {
                char digit = octet.charAt(j);
                if (digit < '0' || digit > '9') {
                    throw invalid();
                }
                number = number * 10 + digit - '0';
            }
            if (number > 255) {
                throw invalid();
            }
            address[i] = (byte) number;
        }
        return address;
    }

    private static byte[] ipv6(String value) {
        int compression = value.indexOf("::");
        if (compression >= 0 && value.indexOf("::", compression + 2) >= 0) {
            throw invalid();
        }
        List<Integer> left;
        List<Integer> right;
        if (compression >= 0) {
            left = ipv6Groups(value.substring(0, compression), false);
            right = ipv6Groups(value.substring(compression + 2), true);
            if (left.size() + right.size() >= 8) {
                throw invalid();
            }
        } else {
            left = ipv6Groups(value, true);
            right = List.of();
            if (left.size() != 8) {
                throw invalid();
            }
        }
        byte[] address = new byte[16];
        for (int i = 0; i < left.size(); i++) {
            putGroup(address, i, left.get(i));
        }
        for (int i = 0; i < right.size(); i++) {
            putGroup(address, 8 - right.size() + i, right.get(i));
        }
        return address;
    }

    private static List<Integer> ipv6Groups(String part, boolean permitIpv4Tail) {
        if (part.isEmpty()) {
            return List.of();
        }
        String[] groups = part.split(":", -1);
        List<Integer> parsed = new ArrayList<>(8);
        for (int i = 0; i < groups.length; i++) {
            String group = groups[i];
            if (group.indexOf('.') >= 0) {
                if (!permitIpv4Tail || i != groups.length - 1) {
                    throw invalid();
                }
                byte[] ipv4 = ipv4(group);
                parsed.add((ipv4[0] & 255) << 8 | (ipv4[1] & 255));
                parsed.add((ipv4[2] & 255) << 8 | (ipv4[3] & 255));
            } else {
                if (group.isEmpty() || group.length() > 4) {
                    throw invalid();
                }
                int number = 0;
                for (int j = 0; j < group.length(); j++) {
                    char digit = group.charAt(j);
                    int decoded = digit >= '0' && digit <= '9' ? digit - '0'
                            : digit >= 'a' && digit <= 'f' ? digit - 'a' + 10
                            : digit >= 'A' && digit <= 'F' ? digit - 'A' + 10 : -1;
                    if (decoded < 0) {
                        throw invalid();
                    }
                    number = number * 16 + decoded;
                }
                parsed.add(number);
            }
            if (parsed.size() > 8) {
                throw invalid();
            }
        }
        return parsed;
    }

    private static void putGroup(byte[] address, int index, int group) {
        address[index * 2] = (byte) (group >>> 8);
        address[index * 2 + 1] = (byte) group;
    }

    int bitLength() {
        return bytes.length * 8;
    }

    boolean matchesPrefix(NumericIp network, int prefixLength) {
        if (bytes.length != network.bytes.length) {
            return false;
        }
        int fullBytes = prefixLength / 8;
        for (int i = 0; i < fullBytes; i++) {
            if (bytes[i] != network.bytes[i]) {
                return false;
            }
        }
        int remainder = prefixLength % 8;
        if (remainder == 0) {
            return true;
        }
        int mask = (255 << (8 - remainder)) & 255;
        return (bytes[fullBytes] & mask) == (network.bytes[fullBytes] & mask);
    }

    /** One IPv6 customer controls a whole /64, so limits count it as one address. */
    String rateSubject() {
        if (bytes.length == 4) {
            return canonical();
        }
        return new NumericIp(Arrays.copyOf(Arrays.copyOf(bytes, 8), 16)).canonical() + "/64";
    }

    String canonical() {
        if (bytes.length == 4) {
            return (bytes[0] & 255) + "." + (bytes[1] & 255) + "."
                    + (bytes[2] & 255) + "." + (bytes[3] & 255);
        }
        int[] groups = new int[8];
        for (int i = 0; i < groups.length; i++) {
            groups[i] = (bytes[i * 2] & 255) << 8 | (bytes[i * 2 + 1] & 255);
        }
        int zeroStart = -1;
        int zeroLength = 1;
        for (int i = 0; i < groups.length;) {
            if (groups[i] != 0) {
                i++;
                continue;
            }
            int start = i;
            while (i < groups.length && groups[i] == 0) {
                i++;
            }
            if (i - start > zeroLength) {
                zeroStart = start;
                zeroLength = i - start;
            }
        }
        StringBuilder result = new StringBuilder();
        for (int i = 0; i < groups.length;) {
            if (i == zeroStart) {
                result.append("::");
                i += zeroLength;
            } else {
                if (!result.isEmpty() && result.charAt(result.length() - 1) != ':') {
                    result.append(':');
                }
                result.append(Integer.toHexString(groups[i++]));
            }
        }
        return result.toString();
    }

    private static InvalidClientIpException invalid() {
        return new InvalidClientIpException("A numeric IPv4 or IPv6 address is required");
    }
}
