package net.minestom.server.network.socket;

import java.util.UUID;
import java.util.function.Function;

/** Shared across the two isolated loaders. Login completes after the channel opens. */
public record ClientInfo(int protocol, String version, Function<String, UUID> verifiedIdentity) {}
