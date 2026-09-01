package com.sparklearn.sql.sources;

import com.sparklearn.sql.catalyst.expressions.Expression;

import java.util.List;

/**
 * 混入接口：标记一个底层 {@code RDD} 能接收引擎下推的过滤条件。
 *
 * <p>{@link com.sparklearn.sql.execution.ScanExec} 在构造时检查持有的 RDD 是否实现了此接口，
 * 如果是则调用 {@link #pushFilters} 把优化器下推到 Scan 节点的谓词传给 RDD。
 * RDD 可以利用这些谓词做更底层的裁剪（如文件级 metrics 跳过），行级残差过滤仍由
 * ScanExec 完成。
 */
public interface SupportsPushdownFilters {

    /**
     * 接收引擎下推的过滤条件。
     *
     * @param filters 优化器推入 Scan 节点的谓词列表（可能为空）
     */
    void pushFilters(List<Expression> filters);
}