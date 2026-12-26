package io.github.xeounxzxu.flowsluice;

/** The state an operator asks for. This is what the policy store persists. */
public enum DesiredState {
    RUNNING,
    PAUSED
}
