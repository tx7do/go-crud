package chroma

// 集合元数据保留键与向量契约辅助。
//
// Chroma 无显式向量维度/度量声明（由 HNSW 配置与首次写入推断），本模块把
// 两者写入集合元数据保留键，供 EnsureCollection 与运维检查使用。

// 集合元数据保留键。
const (
	MetadataKeyDimension = "dimension" // 预期向量维度（int64）
	MetadataKeyDistance  = "distance"  // HNSW 空间（cosine / l2 / ip）
)
