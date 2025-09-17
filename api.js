const express = require('express');
const cors = require('cors');
const fs = require('fs');
const { createPublicClient, http, webSocket, getContract, parseAbi } = require('viem');
const { abstract } = require('viem/chains');

const contractAddress = '0x97593c0d47651cd3f70c1182a591ed7358d3f957';
const stakeAddress = '0xe9f1F7EB7b94a3b11898cdd5F8B7f19ba0b9dE17'.toLowerCase(); // Henüz dağıtılmadı
const rpcUrl = 'https://abstract-mainnet.g.alchemy.com/v2/R-he7FiqKLor7gmosi_XQ6MBnwkviy0b';

const wsUrls = [
  "wss://abstract.api.onfinality.io/ws?apikey=821dd3fc-201d-4df0-92f0-3625beaac607",
  "wss://api.mainnet.abs.xyz/ws	",
  "wss://abstract.drpc.org"
];

const DATA_FILE = 'owners.json';
const STAKED_FILE = 'staked.json'; // Aktif staked dosyası
const TOKEN_START = 0;
const TOKEN_END =554;

// Günlük staked dosyası yönetimi
const getCurrentDate = () => new Date().toISOString().split('T')[0]; // YYYY-MM-DD
const getArchivedStakedFileName = (date) => `staked_${date}.json`; // Eski dosyalar için

// Rate limiting ve batch işleme için yeni değişkenler
const BATCH_SIZE = 5; // Aynı anda işlenecek token sayısı
const DELAY_BETWEEN_BATCHES = 0; // Batch'ler arası bekleme (2 saniye)
const DELAY_BETWEEN_CALLS = 500; // Her çağrı arası bekleme (500ms)
const MAX_RETRIES = 5; // Maksimum retry sayısı
const RETRY_DELAYS = [1000, 2000, 4000, 8000, 16000]; // Exponential backoff

let pendingUpdates = new Set();
let updateTimeout = null;
let isFullSyncRunning = false;

function readJSON(file) {
  try {
    if (!fs.existsSync(file)) return {};
    const content = fs.readFileSync(file, 'utf8');
    if (!content || content.trim() === '') return {};
    return JSON.parse(content);
  } catch (err) {
    console.log(`JSON dosya okuma hatası (${file}): ${err.message}`);
    return {};
  }
}

function writeJSON(file, data) {
  fs.writeFileSync(file, JSON.stringify(data, null, 2));
}

const httpClient = createPublicClient({
  chain: abstract,
  transport: http(rpcUrl)
});

let wsClient;
let useWebSocket = false;

async function initWebSocket() {
  for (const wsUrl of wsUrls) {
    try {
      console.log(`🔌 WSS deneniyor: ${wsUrl}`);
      wsClient = createPublicClient({
        chain: abstract,
        transport: webSocket(wsUrl, {
          reconnect: true,
          timeout: 30000
        })
      });
      await wsClient.getBlockNumber();
      useWebSocket = true;
      console.log(`✅ WSS bağlandı: ${wsUrl}`);
      return;
    } catch (err) {
      console.log(`❌ WSS başarısız (${wsUrl}): ${err.message}`);
    }
  }
  console.log('⚠️ WSS bağlanamadı, HTTP-only modda çalışacak');
  wsClient = httpClient;
  useWebSocket = false;
}

const nftAbi = parseAbi([
  "function ownerOf(uint256 tokenId) view returns (address)",
  "event Transfer(address indexed from, address indexed to, uint256 indexed tokenId)"
]);

const stakingAbi = parseAbi([
  "function stakerOf(uint256 tokenId) view returns (address)"
]);

const nftContract = getContract({
  address: contractAddress,
  abi: nftAbi,
  client: httpClient
});

const stakingContract = getContract({
  address: stakeAddress,
  abi: stakingAbi,
  client: httpClient
});

// ---------- İyileştirilmiş RPC çağrıları ----------
async function sleep(ms) {
  return new Promise(resolve => setTimeout(resolve, ms));
}

async function safeStakerOf(tokenId, retries = MAX_RETRIES) {
  for (let i = 0; i < retries; i++) {
    try {
      await sleep(DELAY_BETWEEN_CALLS);
      const result = await stakingContract.read.stakerOf([BigInt(tokenId)]);
      return result;
    } catch (err) {
      const isQueueError = err.message.includes('queue size exceeded');
      const isBlockError = err.message.includes('Block requested not found');
      
      if (isQueueError || isBlockError) {
        const delay = RETRY_DELAYS[i] || RETRY_DELAYS[RETRY_DELAYS.length - 1];
        console.log(`⏳ Token ${tokenId} stakerOf retry ${i+1}/${retries} - ${delay}ms bekleniyor...`);
        await sleep(delay);
      } else {
        console.log(`❌ Token ${tokenId} stakerOf error: ${err.message}`);
        break;
      }
    }
  }
  return '0x0000000000000000000000000000000000000000';
}

async function safeOwnerOf(tokenId, retries = MAX_RETRIES) {
  for (let i = 0; i < retries; i++) {
    try {
      await sleep(DELAY_BETWEEN_CALLS);
      const result = await nftContract.read.ownerOf([BigInt(tokenId)]);
      return result;
    } catch (err) {
      const isQueueError = err.message.includes('queue size exceeded');
      const isBlockError = err.message.includes('Block requested not found');
      
      if (isQueueError || isBlockError) {
        const delay = RETRY_DELAYS[i] || RETRY_DELAYS[RETRY_DELAYS.length - 1];
        console.log(`⏳ Token ${tokenId} ownerOf retry ${i+1}/${retries} - ${delay}ms bekleniyor...`);
        await sleep(delay);
      } else {
        console.log(`❌ Token ${tokenId} ownerOf error: ${err.message}`);
        break;
      }
    }
  }
  return null;
}

// ---------- Event üzerinden owner bul (genişletilmiş aralık) ----------
async function findOwnerFromEvents(tokenId) {
  try {
    await sleep(DELAY_BETWEEN_CALLS);
    const currentBlock = await httpClient.getBlockNumber();
    const fromBlock = currentBlock - 1000n; // Çok daha geniş aralık (1000 blok)

    const logs = await httpClient.getLogs({
      address: contractAddress,
      event: {
        type: 'event',
        name: 'Transfer',
        inputs: [
          { type: 'address', name: 'from', indexed: true },
          { type: 'address', name: 'to', indexed: true },
          { type: 'uint256', name: 'tokenId', indexed: true }
        ]
      },
      args: { tokenId: BigInt(tokenId) },
      fromBlock: fromBlock > 0n ? fromBlock : 0n,
      toBlock: currentBlock
    });

    if (logs.length > 0) {
      const lastLog = logs[logs.length - 1];
      const to = lastLog.args.to;
      if (to.toLowerCase() === stakeAddress) {
        return { owner: lastLog.args.from, isStaked: true };
      } else {
        return { owner: to, isStaked: false };
      }
    } else {
      return null;
    }
  } catch (err) {
    console.log(`Event query error for token ${tokenId}: ${err.message}`);
    return null;
  }
}

// Global cache'ler
let ownersCache = {};
let stakedCache = {};

// ---------- İyileştirilmiş token güncelleme ----------
async function updateToken(tokenId) {
  try {
    let tokenProcessed = false;

    // Önce staking contract'ını kontrol et
    const staker = await safeStakerOf(tokenId);
    if (staker !== '0x0000000000000000000000000000000000000000') {
      ownersCache[tokenId] = staker;
      stakedCache[tokenId] = staker;
      console.log(`Token ${tokenId} -> STAKED by ${staker}`);
      tokenProcessed = true;
    } else {
      // Staked değilse normal owner'ı bul
      const owner = await safeOwnerOf(tokenId);
      if (owner) {
        ownersCache[tokenId] = owner;
        if (stakedCache[tokenId]) delete stakedCache[tokenId]; // Artık staked değil
        console.log(`Token ${tokenId} -> OWNER ${owner}`);
        tokenProcessed = true;
      }
    }

    // Her iki yöntem de başarısızsa event'lerden dene (fallback)
    if (!tokenProcessed) {
      const eventResult = await findOwnerFromEvents(tokenId);
      if (eventResult) {
        if (eventResult.isStaked) {
          ownersCache[tokenId] = eventResult.owner;
          stakedCache[tokenId] = eventResult.owner;
          console.log(`Token ${tokenId} -> STAKED by ${eventResult.owner} (from events)`);
        } else {
          ownersCache[tokenId] = eventResult.owner;
          if (stakedCache[tokenId]) delete stakedCache[tokenId];
          console.log(`Token ${tokenId} -> OWNER ${eventResult.owner} (from events)`);
        }
        tokenProcessed = true;
      }
    }

    if (!tokenProcessed) {
      console.log(`⚠️ Token ${tokenId} - hiçbir yöntemle bulunamadı`);
    }

    // Her token güncellemesinde dosyaya yazmak yerine cache'i kullan
    // Dosyaya yazma işlemi batch sonunda yapılacak
  } catch (err) {
    console.log(`❌ Token ${tokenId} update error: ${err.message}`);
  }
}

// ---------- Günlük dosya rotasyonu ----------
function rotateStakedFile() {
  const currentDate = getCurrentDate();
  const archivedFileName = getArchivedStakedFileName(currentDate);
  
  // Eğer bugün ilk rotasyon ise, mevcut staked.json'ı arşivle
  if (!fs.existsSync(archivedFileName) && fs.existsSync(STAKED_FILE)) {
    console.log(`📅 Günlük arşivleme: ${STAKED_FILE} -> ${archivedFileName}`);
    
    // Mevcut staked.json'ı bugünün tarihli dosyasına kopyala
    const currentStakedData = readJSON(STAKED_FILE);
    writeJSON(archivedFileName, currentStakedData);
    
    console.log(`📦 ${Object.keys(currentStakedData).length} staked token arşivlendi: ${archivedFileName}`);
  }
  
  // Cache'i aktif staked.json'dan yükle
  stakedCache = readJSON(STAKED_FILE);
  console.log(`📂 Aktif staked dosyası yüklendi: ${STAKED_FILE} (${Object.keys(stakedCache).length} token)`);
}

// ---------- Batch işleme ile full sync ----------
async function fetchAllOwners() {
  if (isFullSyncRunning) {
    console.log('⚠️ Full sync zaten çalışıyor...');
    return;
  }

  isFullSyncRunning = true;
  console.log('🔄 Full sync başlıyor...');
  
  // Günlük dosya rotasyonu
  rotateStakedFile();
  
  // Cache'leri başlat
  ownersCache = readJSON(DATA_FILE);
  
  const totalTokens = TOKEN_END - TOKEN_START + 1;
  const totalBatches = Math.ceil(totalTokens / BATCH_SIZE);
  
  for (let batchIndex = 0; batchIndex < totalBatches; batchIndex++) {
    const startToken = TOKEN_START + (batchIndex * BATCH_SIZE);
    const endToken = Math.min(startToken + BATCH_SIZE - 1, TOKEN_END);
    
    console.log(`📦 Batch ${batchIndex + 1}/${totalBatches} - Token ${startToken}-${endToken}`);
    
    // Bu batch'teki token'ları paralel işle
    const batch = [];
    for (let tokenId = startToken; tokenId <= endToken; tokenId++) {
      batch.push(updateToken(tokenId));
    }
    
    await Promise.all(batch);
    
    // Her batch sonunda dosyaları güncelle
    writeJSON(DATA_FILE, ownersCache);
    writeJSON(STAKED_FILE, stakedCache); // Aktif staked.json'a yaz
    console.log(`💾 Batch ${batchIndex + 1} kaydedildi - Toplam owner: ${Object.keys(ownersCache).length}`);
    
    // Batch'ler arası bekleme
    if (batchIndex < totalBatches - 1) {
      console.log(`⏳ ${DELAY_BETWEEN_BATCHES}ms bekleniyor...`);
      await sleep(DELAY_BETWEEN_BATCHES);
    }
  }
  
  isFullSyncRunning = false;
  console.log(`✅ Full sync tamamlandı. Toplam ${Object.keys(ownersCache).length} token bulundu.`);
}

// ---------- Express API ----------
const app = express();
app.use(cors());

app.get('/owners', (req, res) => {
  // Cache varsa onu kullan, yoksa dosyadan oku
  const data = Object.keys(ownersCache).length > 0 ? ownersCache : readJSON(DATA_FILE);
  res.json(data);
});

app.get('/staked', (req, res) => {
  const date = req.query.date;
  
  try {
    let data = {};
    let actualDate = getCurrentDate();
    
    if (date) {
      // Belirli bir tarih istendi
      const archivedFile = getArchivedStakedFileName(date);
      if (fs.existsSync(archivedFile)) {
        data = readJSON(archivedFile);
        actualDate = date;
      } else {
        return res.status(404).json({ error: `Staked data for ${date} not found` });
      }
    } else {
      // Güncel aktif staked verisi istendi
      data = Object.keys(stakedCache).length > 0 ? stakedCache : readJSON(STAKED_FILE);
    }
    
    res.json({
      date: actualDate,
      totalStaked: Object.keys(data).length,
      data: data
    });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// Tüm tarihleri listele
app.get('/staked/dates', (req, res) => {
  try {
    const files = fs.readdirSync('.').filter(file => file.startsWith('staked_') && file.endsWith('.json'));
    const dates = files.map(file => file.replace('staked_', '').replace('.json', '')).sort().reverse();
    res.json({ availableDates: dates });
  } catch (err) {
    res.status(500).json({ error: 'Could not read staked dates' });
  }
});

// Debug endpoint - token durumunu kontrol et
app.get('/debug/:tokenId', async (req, res) => {
  const tokenId = parseInt(req.params.tokenId);
  
  try {
    console.log(`🔍 Debug Token ${tokenId} başlıyor...`);
    
    // Cache durumu
    const cacheOwner = ownersCache[tokenId];
    const cacheStaked = stakedCache[tokenId];
    
    // Blockchain durumu
    const staker = await safeStakerOf(tokenId);
    const owner = await safeOwnerOf(tokenId);
    
    // Dosya durumu
    const fileOwners = readJSON(DATA_FILE);
    const fileStaked = readJSON(STAKED_FILE);
    
    const result = {
      tokenId,
      cache: {
        owner: cacheOwner,
        staked: cacheStaked
      },
      blockchain: {
        staker: staker,
        owner: owner,
        isStaked: staker !== '0x0000000000000000000000000000000000000000'
      },
      files: {
        owner: fileOwners[tokenId],
        staked: fileStaked[tokenId]
      }
    };
    
    console.log(`📊 Token ${tokenId} debug:`, result);
    res.json(result);
    
  } catch (error) {
    console.error(`❌ Debug error for token ${tokenId}:`, error);
    res.status(500).json({ error: error.message });
  }
});



app.listen(process.env.PORT || 3001, async () => {
  console.log(`🚀 API http://localhost:${process.env.PORT || 3001} üzerinde çalışıyor`);

  // Günlük dosya rotasyonu
  rotateStakedFile();

  // Cache'leri başlat
  ownersCache = readJSON(DATA_FILE);
  console.log(`📂 Mevcut data yüklendi - Owners: ${Object.keys(ownersCache).length}, Staked: ${Object.keys(stakedCache).length}`);

  await initWebSocket();
  await fetchAllOwners();

  if (useWebSocket) setupEventWatcher();
  scheduleMidnightReset();
});

// ---------- İyileştirilmiş event watcher ----------
function setupEventWatcher() {
  if (!useWebSocket) return console.log('⚠️ WSS aktif değil, event listener devre dışı');

  console.log('🟢 Event listener kuruluyor...');

  let unwatch = null;
  let retryCount = 0;
  const maxRetries = 10;

  function startWatching() {
    try {
      unwatch = wsClient.watchEvent({
        address: contractAddress,
        event: {
          type: 'event',
          name: 'Transfer',
          inputs: [
            { type: 'address', name: 'from', indexed: true },
            { type: 'address', name: 'to', indexed: true },
            { type: 'uint256', name: 'tokenId', indexed: true }
          ]
        },
        onLogs: async (logs) => {
          retryCount = 0;
          
          // Her log'u işle ve blockchain'den doğrula
          for (const log of logs) {
            const tokenId = log.args.tokenId.toString();
            const from = log.args.from;
            const to = log.args.to;
            
            console.log(`📨 Transfer event: Token ${tokenId} from ${from} to ${to}`);
            console.log(`🔍 Blockchain'den doğrulanıyor...`);
            
            // Blockchain'den gerçek durumu sorgula
            await updateToken(tokenId);
          }

          // Blockchain doğrulaması sonrası dosyaları kaydet
          writeJSON(DATA_FILE, ownersCache);
          writeJSON(STAKED_FILE, stakedCache);
          console.log(`💾 ${logs.length} token blockchain doğrulaması ile dosyaya kaydedildi`);
        },
        onError: (err) => {
          console.log(`❌ WSS error: ${err.message}`);
          if (unwatch) {
            try { 
              unwatch(); 
            } catch (e) {
              console.log(`Unwatch error: ${e.message}`);
            }
          }
          
          if (retryCount < maxRetries) {
            retryCount++;
            const delay = Math.min(2000 * retryCount, 30000);
            console.log(`🔄 WSS yeniden bağlanılıyor... (${retryCount}/${maxRetries}) - ${delay}ms`);
            setTimeout(startWatching, delay);
          } else {
            console.log('⛔ WSS devre dışı, HTTP-only modda devam ediliyor');
            useWebSocket = false;
          }
        }
      });
    } catch (err) {
      console.log(`WSS watcher başlatma hatası: ${err.message}`);
    }
  }

  startWatching();
}

// ---------- İyileştirilmiş midnight reset ----------
function scheduleMidnightReset() {
  const now = new Date();
  const nextMidnight = new Date(now.getFullYear(), now.getMonth(), now.getDate() + 1, 0, 0, 0, 0);
  const msUntilMidnight = nextMidnight.getTime() - now.getTime();
  
  console.log(`⏰ Bir sonraki full sync: ${nextMidnight.toLocaleString('tr-TR')}`);
  
  setTimeout(async () => {
    console.log('🌙 Gece sıfırlaması başlıyor...');
    // Günlük dosya rotasyonu
    rotateStakedFile();
    await fetchAllOwners();
    scheduleMidnightReset();
  }, msUntilMidnight);
}

// ---------- Graceful shutdown ----------
process.on('SIGINT', () => {
  console.log('\n🛑 Uygulama kapatılıyor...');
  if (updateTimeout) clearTimeout(updateTimeout);
  process.exit(0);
});

process.on('uncaughtException', (err) => {
  console.log(`💥 Uncaught Exception: ${err.message}`);
  console.log(err.stack);
});

process.on('unhandledRejection', (reason, promise) => {
  console.log('💥 Unhandled Rejection at:', promise, 'reason:', reason);
});