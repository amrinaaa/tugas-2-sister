# Distributed Synchronization System 🚀

## Gambaran Umum
Proyek ini adalah implementasi sistem terdistribusi modular yang menyediakan layanan **Lock**, **Queue**, dan **Cache Coherence** yang **fault-tolerant**.  
Semua service di-containerize menggunakan **Docker** dan di-orchestrate dengan **Docker Compose**.

---

## ✨ Fitur Utama

### A. Distributed Lock Manager (25 Poin)
- ✅ Implementasi Lock menggunakan Raft Consensus  
- ✅ Minimum 3 nodes yang dapat saling berkomunikasi  
- ✅ Support untuk shared dan exclusive locks  
- ✅ Handle network partition scenarios  
- ✅ Implementasi deadlock detection  

### B. Distributed Queue System (20 Poin)
- ✅ Implementasi Queue menggunakan consistent hashing  
- ✅ Support untuk multiple producers dan consumers  
- ✅ Implementasi message persistence dan recovery  
- ✅ Handle node failure tanpa kehilangan data  
- ✅ Support untuk at-least-once delivery guarantee  

### C. Distributed Cache Coherence (15 Poin)
- ✅ Implementasi cache coherence protocol (MESI)  
- ✅ Support untuk multiple cache nodes  
- ✅ Handle cache invalidation dan update propagation  
- ✅ Implementasi cache replacement policy (LRU)  
- ✅ Performance monitoring dan metrics collection  

### D. Containerization (10 Poin)
- ✅ Buat Dockerfile untuk setiap komponen  
- ✅ Implementasi docker-compose untuk orchestration  
- ✅ Support untuk scaling nodes secara dinamis  
- ✅ Environment configuration menggunakan `.env` files  

---

## ⚙️ Cara Menjalankan Proyek

1. **Prasyarat**  
   Pastikan **Docker** dan **Docker Compose** berjalan.

2. **Konfigurasi Lingkungan**  
   Variabel lingkungan di `docker-compose.yml` dan `.env`.  
   Default: 3 node per jenis layanan.

3. **Build dan Run**
```bash
docker-compose build
docker-compose up
