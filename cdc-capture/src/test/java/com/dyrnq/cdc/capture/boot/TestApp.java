package com.dyrnq.cdc.capture.boot;

/**
 * The startup class of the tests of the configuration.
 *
 * <p>It is in a package of its own on purpose: Solon scans the package of the class it starts
 * from, and a test of the configuration does not want the beans of the capture (they would want
 * a source and a message queue).
 */
public class TestApp {}
