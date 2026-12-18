package com.zifang.z.olap;

/**
 * 运行观测快照。
 */
public record OlapStats(
        int tables,
        long rows,
        long memoryRows,
        int segments,
        long segmentBytes,
        long walBytes,
        long flushes,
        long queries,
        long ingestedRows,
        long scannedSegments,
        long prunedSegments) {
}
