package com.zifang.z.olap;

/**
 * z-olap 运行时异常。
 */
public class OlapException extends RuntimeException {
    public OlapException(String message) {
        super(message);
    }

    public OlapException(String message, Throwable cause) {
        super(message, cause);
    }
}
