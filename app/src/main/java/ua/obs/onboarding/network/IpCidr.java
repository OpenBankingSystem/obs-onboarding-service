package ua.obs.onboarding.network;

/** A numeric IP prefix; a single address without a slash means /32 or /128. */
final class IpCidr {
    private final NumericIp address;
    private final int prefixLength;

    private IpCidr(NumericIp address, int prefixLength) {
        this.address = address;
        this.prefixLength = prefixLength;
    }

    static IpCidr parse(String configuredValue) {
        if (configuredValue == null) {
            throw new IllegalArgumentException("CIDR must not be null");
        }
        String value = configuredValue.trim();
        String[] parts = value.split("/", -1);
        if (parts.length > 2) {
            throw new IllegalArgumentException("CIDR must have at most one prefix separator");
        }
        NumericIp address = NumericIp.parse(parts[0]);
        int prefixLength = address.bitLength();
        if (parts.length == 2) {
            String prefix = parts[1];
            if (prefix.isEmpty() || prefix.length() > 3
                    || (prefix.length() > 1 && prefix.charAt(0) == '0')) {
                throw new IllegalArgumentException("Invalid CIDR prefix length");
            }
            prefixLength = 0;
            for (int i = 0; i < prefix.length(); i++) {
                char digit = prefix.charAt(i);
                if (digit < '0' || digit > '9') {
                    throw new IllegalArgumentException("Invalid CIDR prefix length");
                }
                prefixLength = prefixLength * 10 + digit - '0';
            }
            if (prefixLength > address.bitLength()) {
                throw new IllegalArgumentException("CIDR prefix exceeds address width");
            }
        }
        return new IpCidr(address, prefixLength);
    }

    boolean contains(NumericIp candidate) {
        return candidate.matchesPrefix(address, prefixLength);
    }
}
