# RAG Pipeline Design

The Retrieval-Augmented Generation pipeline chunks knowledge documents, embeds them into a vector store, and answers questions using retrieved context only.

Hybrid search combines dense vector similarity with BM25 keyword search. Candidate rankings are fused with Reciprocal Rank Fusion (RRF).
A cross-encoder reranker then scores query-document pairs and keeps the top passages.
Final answers are grounded in the retrieved snippets and include citations back to source documents and chunk IDs.
