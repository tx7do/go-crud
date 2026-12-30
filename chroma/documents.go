package chroma

import (
	"context"
	"fmt"

	chroma "github.com/amikos-tech/chroma-go/pkg/api/v2"

	"github.com/tx7do/go-wind/log"
)

// UpsertDocuments 写入（upsert）一批实体记录（ID/text/metadata/embedding）。
func (c *Client) UpsertDocuments(ctx context.Context, collectionName string, ents any) error {
	return c.writeDocuments(ctx, collectionName, ents, true)
}

// AddDocuments 写入（add；同 ID 已存在时报错）一批实体记录。
func (c *Client) AddDocuments(ctx context.Context, collectionName string, ents any) error {
	return c.writeDocuments(ctx, collectionName, ents, false)
}

// writeDocuments 统一写入通道：实体切片 → 记录四元组 → SDK 选项。
func (c *Client) writeDocuments(ctx context.Context, collectionName string, ents any, upsert bool) error {
	col, err := c.collection(ctx, collectionName)
	if err != nil {
		return err
	}

	ids, texts, metadatas, embs, err := encodeEntities(ents)
	if err != nil {
		return err
	}
	if len(ids) == 0 {
		return nil
	}

	opts := make([]chroma.CollectionAddOption, 0, 8)
	idArgs := make([]chroma.DocumentID, 0, len(ids))
	for _, id := range ids {
		idArgs = append(idArgs, chroma.DocumentID(id))
	}
	opts = append(opts, chroma.WithIDs(idArgs...))
	if len(texts) > 0 {
		opts = append(opts, chroma.WithTexts(texts...))
	}
	if len(embs) > 0 {
		opts = append(opts, chroma.WithEmbeddings(toChromaEmbeddings(embs)...))
	}
	if len(metadatas) > 0 {
		dms := make([]chroma.DocumentMetadata, 0, len(metadatas))
		for _, md := range metadatas {
			dm, err := newDocumentMetadata(md)
			if err != nil {
				return wrapError(err, ErrInsertDocument)
			}
			dms = append(dms, dm)
		}
		opts = append(opts, chroma.WithMetadatas(dms...))
	}

	if upsert {
		err = col.Upsert(ctx, opts...)
	} else {
		err = col.Add(ctx, opts...)
	}
	if err != nil {
		log.Error(ctx, fmt.Sprintf("write documents failed: %v", err))
		return wrapError(err, ErrInsertDocument)
	}
	return nil
}

// allNonEmpty 判断二维切片全部行非空。
func allNonEmpty(embs [][]float32) bool {
	for _, e := range embs {
		if len(e) == 0 {
			return false
		}
	}
	return true
}

// allNonEmptyStr 判断字符串切片全部非空。
func allNonEmptyStr(texts []string) bool {
	for _, t := range texts {
		if t == "" {
			return false
		}
	}
	return true
}

// encodeEntities 把任意实体切片编码为记录四元组（反射/json 驱动）。
func encodeEntities(ents any) (ids []string, texts []string, metadatas []map[string]any, embs [][]float32, err error) {
	items, err := entitiesToSlice(ents)
	if err != nil {
		return nil, nil, nil, nil, err
	}
	ids = make([]string, 0, len(items))
	texts = make([]string, 0, len(items))
	metadatas = make([]map[string]any, 0, len(items))
	embs = make([][]float32, 0, len(items))

	for _, item := range items {
		var id, text string
		var md map[string]any
		var emb []float32
		id, text, md, emb, err = encodeEntityAny(item)
		if err != nil {
			return nil, nil, nil, nil, err
		}
		ids = append(ids, id)
		texts = append(texts, text)
		metadatas = append(metadatas, md)
		embs = append(embs, emb)
	}
	return ids, texts, metadatas, embs, nil
}

// GetDocuments 按过滤/ID 列表取回文档（含 limit/offset 分页），返回原始行。
func (c *Client) GetDocuments(ctx context.Context, collectionName string, where chroma.WhereFilter, whereDoc chroma.WhereDocumentFilter, ids []string, limit, offset int) ([]*RecordRow, error) {
	col, err := c.collection(ctx, collectionName)
	if err != nil {
		return nil, err
	}

	opts := make([]chroma.CollectionGetOption, 0, 8)
	opts = append(opts, chroma.WithInclude(chroma.IncludeDocuments, chroma.IncludeMetadatas, chroma.IncludeEmbeddings))
	if where != nil {
		opts = append(opts, chroma.WithWhere(where))
	}
	if whereDoc != nil {
		opts = append(opts, chroma.WithWhereDocument(whereDoc))
	}
	if len(ids) > 0 {
		idArgs := make([]chroma.DocumentID, 0, len(ids))
		for _, id := range ids {
			idArgs = append(idArgs, chroma.DocumentID(id))
		}
		opts = append(opts, chroma.WithIDs(idArgs...))
	}
	if limit > 0 {
		opts = append(opts, chroma.WithLimit(limit))
	}
	if offset > 0 {
		opts = append(opts, chroma.WithOffset(offset))
	}

	res, err := col.Get(ctx, opts...)
	if err != nil {
		return nil, wrapError(err, ErrGetDocument)
	}
	return decodeGetResult(res)
}

// UpdateDocuments 按过滤条件删除后重写（Chroma 无按过滤部分更新；
// 语义为「过滤命中 → 按 ID 部分更新」的受限版，见 README 局限）。
func (c *Client) UpdateDocuments(ctx context.Context, collectionName string, ents any) error {
	col, err := c.collection(ctx, collectionName)
	if err != nil {
		return err
	}

	ids, texts, metadatas, embs, err := encodeEntities(ents)
	if err != nil {
		return err
	}
	if len(ids) == 0 {
		return nil
	}

	opts := make([]chroma.CollectionUpdateOption, 0, 8)
	idArgs := make([]chroma.DocumentID, 0, len(ids))
	for _, id := range ids {
		idArgs = append(idArgs, chroma.DocumentID(id))
	}
	opts = append(opts, chroma.WithIDsUpdate(idArgs...))
	if len(texts) > 0 && allNonEmptyStr(texts) {
		opts = append(opts, chroma.WithTextsUpdate(texts...))
	}
	if len(embs) > 0 && allNonEmpty(embs) {
		opts = append(opts, chroma.WithEmbeddingsUpdate(toChromaEmbeddings(embs)...))
	}
	if len(metadatas) > 0 {
		dms := make([]chroma.DocumentMetadata, 0, len(metadatas))
		for _, md := range metadatas {
			dm, err := newDocumentMetadata(md)
			if err != nil {
				return wrapError(err, ErrUpdateDocument)
			}
			dms = append(dms, dm)
		}
		opts = append(opts, chroma.WithMetadatasUpdate(dms...))
	}

	if err := col.Update(ctx, opts...); err != nil {
		log.Error(ctx, fmt.Sprintf("update documents failed: %v", err))
		return wrapError(err, ErrUpdateDocument)
	}
	return nil
}

// DeleteByFilter 按过滤条件删除文档（服务端执行），返回删除条数。
// 过滤器为空视为编程错误（fail-closed，禁止全量删除）。
func (c *Client) DeleteByFilter(ctx context.Context, collectionName string, where chroma.WhereFilter, whereDoc chroma.WhereDocumentFilter) (int64, error) {
	if where == nil && whereDoc == nil {
		return 0, fmt.Errorf("%w: delete requires a non-empty filter", ErrInvalidRequest)
	}
	col, err := c.collection(ctx, collectionName)
	if err != nil {
		return 0, err
	}

	// 先取命中数（Delete 不返回删除数）
	var limit int
	n, err := col.Count(ctx)
	if err == nil {
		limit = n
	}
	opts := make([]chroma.CollectionDeleteOption, 0, 4)
	if where != nil {
		opts = append(opts, chroma.WithWhere(where))
	}
	if whereDoc != nil {
		opts = append(opts, chroma.WithWhereDocument(whereDoc))
	}
	if err := col.Delete(ctx, opts...); err != nil {
		return 0, wrapError(err, ErrDeleteDocument)
	}

	after, err := col.Count(ctx)
	if err != nil {
		return 0, nil
	}
	deleted := int64(limit - after)
	if deleted < 0 {
		deleted = 0
	}
	return deleted, nil
}

// DeleteByIDs 按主键列表删除文档。
func (c *Client) DeleteByIDs(ctx context.Context, collectionName string, ids []string) error {
	if len(ids) == 0 {
		return fmt.Errorf("%w: document ids are empty", ErrInvalidRequest)
	}
	col, err := c.collection(ctx, collectionName)
	if err != nil {
		return err
	}
	idArgs := make([]chroma.DocumentID, 0, len(ids))
	for _, id := range ids {
		idArgs = append(idArgs, chroma.DocumentID(id))
	}
	if err := col.Delete(ctx, chroma.WithIDs(idArgs...)); err != nil {
		return wrapError(err, ErrDeleteDocument)
	}
	return nil
}

// QueryByVectors 统一向量检索：向量 + 可选元数据/文档过滤 → 相似度降序结果。
func (c *Client) QueryByVectors(ctx context.Context, collectionName string, vectors [][]float32, topK int, where chroma.WhereFilter, whereDoc chroma.WhereDocumentFilter) (chroma.QueryResult, error) {
	if len(vectors) == 0 || len(vectors[0]) == 0 {
		return nil, fmt.Errorf("%w: query vectors are empty", ErrInvalidVectorQuery)
	}
	col, err := c.collection(ctx, collectionName)
	if err != nil {
		return nil, err
	}

	opts := make([]chroma.CollectionQueryOption, 0, 6)
	opts = append(opts, chroma.WithQueryEmbeddings(toChromaEmbeddings(vectors)...))
	if topK > 0 {
		opts = append(opts, chroma.WithNResults(topK))
	}
	opts = append(opts, chroma.WithInclude(chroma.IncludeDocuments, chroma.IncludeMetadatas, chroma.IncludeDistances))
	if where != nil {
		opts = append(opts, chroma.WithWhere(where))
	}
	if whereDoc != nil {
		opts = append(opts, chroma.WithWhereDocument(whereDoc))
	}

	res, err := col.Query(ctx, opts...)
	if err != nil {
		return nil, wrapError(err, ErrSearchDocument)
	}
	return res, nil
}

// updateDocumentsFull 按 ID 全量重写记录（id/text/metadata/embedding 全携带）。
func (c *Client) updateDocumentsFull(ctx context.Context, collectionName string, docs []map[string]any, rows []*RecordRow) error {
	col, err := c.collection(ctx, collectionName)
	if err != nil {
		return err
	}

	opts := make([]chroma.CollectionUpdateOption, 0, 8)
	idArgs := make([]chroma.DocumentID, 0, len(docs))
	for _, doc := range docs {
		idArgs = append(idArgs, chroma.DocumentID(docIdentifierOf(doc)))
	}
	opts = append(opts, chroma.WithIDsUpdate(idArgs...))

	texts := make([]string, 0, len(rows))
	for _, row := range rows {
		texts = append(texts, row.Text)
	}
	if allNonEmptyStr(texts) {
		opts = append(opts, chroma.WithTextsUpdate(texts...))
	}

	mds := make([]chroma.DocumentMetadata, 0, len(docs))
	for _, doc := range docs {
		dm, err := newDocumentMetadata(encodeMetadata(doc))
		if err != nil {
			return wrapError(err, ErrUpdateDocument)
		}
		mds = append(mds, dm)
	}
	if len(mds) > 0 {
		opts = append(opts, chroma.WithMetadatasUpdate(mds...))
	}

	embs := make([][]float32, 0, len(rows))
	for _, row := range rows {
		embs = append(embs, row.Embedding)
	}
	if len(embs) > 0 && allNonEmpty(embs) {
		opts = append(opts, chroma.WithEmbeddingsUpdate(toChromaEmbeddings(embs)...))
	}

	if err := col.Update(ctx, opts...); err != nil {
		log.Error(ctx, fmt.Sprintf("update documents failed: %v", err))
		return wrapError(err, ErrUpdateDocument)
	}
	return nil
}

// docIdentifierOf 读更新文档的 id 键。
func docIdentifierOf(doc map[string]any) string {
	if v, ok := doc["id"].(string); ok {
		return v
	}
	return ""
}
