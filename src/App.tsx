import React, { useState, useEffect, useRef, useCallback } from 'react';
import mqtt, { MqttClient } from 'mqtt';
import { Thermometer, Droplets, Mic, MicOff, Power, Activity, Wifi, WifiOff, Settings, Zap } from 'lucide-react';

function useLatest<T>(value: T) {
  const ref = useRef(value);
  ref.current = value;
  return ref;
}

export default function App() {
  const [brokerStatus, setBrokerStatus] = useState({ b1: false, b2: false, b3: false });
  const [sensorData, setSensorData] = useState({ suhu: 0, kelembapan: 0 });
  const [relayState, setRelayState] = useState({ 1: false, 2: false, 3: false, 4: false });
  const [polaState, setPolaState] = useState({ 1: false, 2: false });
  const [logs, setLogs] = useState<{ id: number, time: string, text: string, type: 'info' | 'in' | 'out' }[]>([]);
  const [isListening, setIsListening] = useState(false);
  const [recognizedText, setRecognizedText] = useState('');
  
  const clientsRef = useRef<{ b1: MqttClient | null, b2: MqttClient | null, b3: MqttClient | null }>({ b1: null, b2: null, b3: null });
  const isListeningRef = useLatest(isListening);
  const sensorDataRef = useLatest(sensorData);
  const relayStateRef = useLatest(relayState);
  const polaStateRef = useLatest(polaState);
  const logIdRef = useRef(0);

  const addLog = useCallback((text: string, type: 'info' | 'in' | 'out' = 'info') => {
    setLogs(prev => {
      const newLog = { id: logIdRef.current++, time: new Date().toLocaleTimeString('id-ID'), text, type };
      return [newLog, ...prev].slice(0, 100);
    });
  }, []);

  const publishToAll = useCallback((topic: string, payload: string) => {
    const clients = clientsRef.current;
    if (clients.b1?.connected) clients.b1.publish(topic, payload, { qos: 0 });
    if (clients.b2?.connected) clients.b2.publish(topic, payload, { qos: 0 });
    if (clients.b3?.connected) clients.b3.publish(topic, payload, { qos: 0 });
    addLog(`Publish ${topic}: ${payload}`, 'out');
  }, [addLog]);

  useEffect(() => {
    const clientIdSuffix = Math.random().toString(16).substring(2, 10);
    
    const protocol = window.location.protocol === 'https:' ? 'wss' : 'ws';
    const mPort = window.location.protocol === 'https:' ? '8081' : '8080';
    
    // Broker 1: Mosquitto Public
    if (!clientsRef.current.b1) {
      const client1 = mqtt.connect(`${protocol}://test.mosquitto.org:${mPort}/mqtt`, {
        clientId: `ESP32_Web_B1_${clientIdSuffix}`,
      });
      client1.on('connect', () => {
        setBrokerStatus(s => ({ ...s, b1: true }));
        client1.subscribe('iot/sensor/suhu', { qos: 0 });
        client1.subscribe('iot/sensor/kelembapan', { qos: 0 });
        addLog('Broker 1 (Mosquitto) terhubung', 'info');
      });
      client1.on('disconnect', () => setBrokerStatus(s => ({ ...s, b1: false })));
      client1.on('offline', () => setBrokerStatus(s => ({ ...s, b1: false })));
      client1.on('reconnect', () => setBrokerStatus(s => ({ ...s, b1: false })));
      client1.on('message', (topic, message) => handleMessage(topic, message, 'B1'));
      clientsRef.current.b1 = client1;
    }

    // Broker 3: Mosquitto Auth
    if (!clientsRef.current.b3) {
      const client3 = mqtt.connect(`${protocol}://test.mosquitto.org:${mPort}/mqtt`, {
        clientId: `ESP32_Web_B3_${clientIdSuffix}`,
        username: 'rw',
        password: 'readwrite',
      });
      client3.on('connect', () => {
        setBrokerStatus(s => ({ ...s, b3: true }));
        client3.subscribe('iot/sensor/suhu', { qos: 0 });
        client3.subscribe('iot/sensor/kelembapan', { qos: 0 });
        addLog('Broker 3 (Mosquitto Auth) terhubung', 'info');
      });
      client3.on('disconnect', () => setBrokerStatus(s => ({ ...s, b3: false })));
      client3.on('offline', () => setBrokerStatus(s => ({ ...s, b3: false })));
      client3.on('reconnect', () => setBrokerStatus(s => ({ ...s, b3: false })));
      client3.on('message', (topic, message) => handleMessage(topic, message, 'B3'));
      clientsRef.current.b3 = client3;
    }

    return () => {
      // Prevent closing in dev mode if possible, but keep cleanup clean
    };
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, []);

  // Broker 2: Flespi
  useEffect(() => {
    if (!clientsRef.current.b2) {
      const clientIdSuffix = Math.random().toString(16).substring(2, 10);
      const protocol = window.location.protocol === 'https:' ? 'wss' : 'ws';
      const fPort = window.location.protocol === 'https:' ? '443' : '80';
      const client2 = mqtt.connect(`${protocol}://mqtt.flespi.io:${fPort}`, {
        clientId: `ESP32_Web_B2_${clientIdSuffix}`,
        username: '0bxvqktabKTJFS1SEnHMQyr7nVoto2bn4frFFoZxqOE7elWsyvd2EJ7fplanIHvp',
        password: '',
      });
      client2.on('connect', () => {
        setBrokerStatus(s => ({ ...s, b2: true }));
        client2.subscribe('iot/sensor/suhu', { qos: 0 });
        client2.subscribe('iot/sensor/kelembapan', { qos: 0 });
        addLog('Broker 2 (Flespi) terhubung', 'info');
      });
      client2.on('error', (err) => {
        addLog(`Flespi Error: ${err.message}`, 'info');
        setBrokerStatus(s => ({ ...s, b2: false }));
      });
      client2.on('disconnect', () => setBrokerStatus(s => ({ ...s, b2: false })));
      client2.on('offline', () => setBrokerStatus(s => ({ ...s, b2: false })));
      client2.on('message', (topic, message) => handleMessage(topic, message, 'B2'));
      clientsRef.current.b2 = client2;
    }
  }, [addLog]);

  const handleMessage = useCallback((topic: string, message: Buffer, source: string) => {
    const payload = message.toString();
    // Prevent flooding logs with sensor data unless needed, but requirement says "tampilkan pesan masuk"
    if (!topic.includes('sensor')) {
      addLog(`[${source}] ${topic}: ${payload}`, 'in');
    }
    
    if (topic === 'iot/sensor/suhu') {
      const val = parseFloat(payload);
      if (!isNaN(val)) setSensorData(s => ({ ...s, suhu: val }));
    } else if (topic === 'iot/sensor/kelembapan') {
      const val = parseFloat(payload);
      if (!isNaN(val)) setSensorData(s => ({ ...s, kelembapan: val }));
    }
  }, [addLog]);

  // Voice setup
  const recognitionRef = useRef<any>(null);
  
  useEffect(() => {
    const SpeechRecognition = (window as any).SpeechRecognition || (window as any).webkitSpeechRecognition;
    if (SpeechRecognition) {
      const recognition = new SpeechRecognition();
      recognition.continuous = true;
      recognition.interimResults = false;
      recognition.lang = 'id-ID';
      
      recognition.onresult = (event: any) => {
        const lastResult = event.results[event.results.length - 1];
        if (lastResult.isFinal) {
          const text = lastResult[0].transcript.trim().toLowerCase();
          setRecognizedText(text);
          processVoiceCommand(text);
        }
      };
      
      recognition.onend = () => {
        if (isListeningRef.current) {
          try {
            recognition.start();
          } catch(e) {}
        }
      };
      
      recognition.onerror = (e: any) => {
        console.error('Speech recognition error', e.error);
        if (e.error === 'not-allowed') {
          setIsListening(false);
          addLog('Mikrofon tidak diizinkan', 'info');
        }
      };
      
      recognitionRef.current = recognition;
    } else {
      addLog('Browser tidak mendukung Web Speech API', 'info');
    }
    
    return () => {
      if (recognitionRef.current) {
        recognitionRef.current.onend = null;
        recognitionRef.current.stop();
      }
    };
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, []);

  useEffect(() => {
    if (recognitionRef.current) {
      try {
        if (isListening) {
          recognitionRef.current.start();
          addLog('Mendengarkan...', 'info');
        } else {
          recognitionRef.current.stop();
          addLog('Speech recognition dihentikan', 'info');
        }
      } catch (e) {}
    }
  }, [isListening, addLog]);

  const speak = useCallback((text: string) => {
    const synth = window.speechSynthesis;
    // Cancel any ongoing speech
    synth.cancel();
    const utterance = new SpeechSynthesisUtterance(text);
    utterance.lang = 'id-ID';
    synth.speak(utterance);
    addLog(`VOICE: ${text}`, 'info');
  }, [addLog]);

  const processVoiceCommand = useCallback((text: string) => {
    addLog(`Diberi perintah: "${text}"`, 'info');
    
    const isPolaActive = polaStateRef.current[1] || polaStateRef.current[2];

    const confirmVoice = (msg: string) => speak(msg);

    // RELAY ON
    if (text.includes('relay satu') && (text.includes('nyala') || text.includes('hidup') || text.includes('on'))) {
      if(!isPolaActive) toggleRelayInternal(1, true);
      confirmVoice('Relay satu dinyalakan');
    } else if (text.includes('relay dua') && (text.includes('nyala') || text.includes('hidup') || text.includes('on'))) {
      if(!isPolaActive) toggleRelayInternal(2, true);
      confirmVoice('Relay dua dinyalakan');
    } else if (text.includes('relay tiga') && (text.includes('nyala') || text.includes('hidup') || text.includes('on'))) {
      if(!isPolaActive) toggleRelayInternal(3, true);
      confirmVoice('Relay tiga dinyalakan');
    } else if (text.includes('relay empat') && (text.includes('nyala') || text.includes('hidup') || text.includes('on'))) {
      if(!isPolaActive) toggleRelayInternal(4, true);
      confirmVoice('Relay empat dinyalakan');
    }
    // RELAY OFF
    else if (text.includes('relay satu') && (text.includes('mati') || text.includes('off'))) {
      if(!isPolaActive) toggleRelayInternal(1, false);
      confirmVoice('Relay satu dimatikan');
    } else if (text.includes('relay dua') && (text.includes('mati') || text.includes('off'))) {
      if(!isPolaActive) toggleRelayInternal(2, false);
      confirmVoice('Relay dua dimatikan');
    } else if (text.includes('relay tiga') && (text.includes('mati') || text.includes('off'))) {
      if(!isPolaActive) toggleRelayInternal(3, false);
      confirmVoice('Relay tiga dimatikan');
    } else if (text.includes('relay empat') && (text.includes('mati') || text.includes('off'))) {
      if(!isPolaActive) toggleRelayInternal(4, false);
      confirmVoice('Relay empat dimatikan');
    }
    // POLA
    else if ((text.includes('pola satu') || text.includes('pilih satu')) && (text.includes('nyala') || text.includes('hidup') || text.includes('aktif'))) {
      togglePolaInternal(1, true);
      confirmVoice('Pola satu diaktifkan');
    } else if ((text.includes('pola dua') || text.includes('pilih dua')) && (text.includes('nyala') || text.includes('hidup') || text.includes('aktif'))) {
      togglePolaInternal(2, true);
      confirmVoice('Pola dua diaktifkan');
    } else if (text.includes('pola satu') && (text.includes('mati') || text.includes('stop'))) {
      togglePolaInternal(1, false);
      confirmVoice('Pola satu dimatikan');
    } else if (text.includes('pola dua') && (text.includes('mati') || text.includes('stop'))) {
      togglePolaInternal(2, false);
      confirmVoice('Pola dua dimatikan');
    } else if (text.includes('semua pola') && (text.includes('mati') || text.includes('stop'))) {
      togglePolaInternal(1, false);
      togglePolaInternal(2, false);
      confirmVoice('Semua pola dimatikan');
    }
    // SENSOR
    else if (text.includes('sensor') || text.includes('suhu') || text.includes('kelembapan')) {
      const { suhu, kelembapan } = sensorDataRef.current;
      speak(`Suhu saat ini ${suhu} derajat celcius, kelembapan saat ini ${kelembapan} persen`);
    }
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [speak]);

  const toggleRelayInternal = (id: 1|2|3|4, forceState: boolean) => {
    setRelayState(s => ({ ...s, [id]: forceState }));
    publishToAll(`iot/relay/${id}`, forceState ? 'ON' : 'OFF');
  };

  const togglePolaInternal = (id: 1|2, forceState: boolean) => {
    setPolaState(s => ({ ...s, [id]: forceState }));
    publishToAll(`iot/pola/${id}`, forceState ? 'ON' : 'OFF');
  };

  const toggleRelay = (id: 1|2|3|4) => {
    if (polaState[1] || polaState[2]) return;
    const newState = !relayState[id];
    toggleRelayInternal(id, newState);
  };

  const togglePola = (id: 1|2) => {
    const newState = !polaState[id];
    togglePolaInternal(id, newState);
  };

  const isAnyPolaActive = polaState[1] || polaState[2];

  return (
    <div className="min-h-screen bg-neutral-950 text-neutral-100 font-sans selection:bg-orange-500/30">
      <div className="max-w-6xl mx-auto p-4 sm:p-6 lg:p-8">
        
        {/* Header */}
        <header className="flex flex-col sm:flex-row items-start sm:items-center justify-between mb-8 pb-4 border-b border-neutral-800">
          <div>
            <h1 className="text-3xl font-bold text-white tracking-tight flex items-center gap-3">
              <Zap className="h-8 w-8 text-orange-500" />
              IoT Dashboard
            </h1>
            <p className="text-neutral-400 mt-1">Multi-Broker Command Center</p>
          </div>
          
          <div className="flex gap-4 mt-4 sm:mt-0">
            {/* Broker Status Badges */}
            <div className="flex gap-3 bg-neutral-900 border border-neutral-800 rounded-full px-4 py-2 items-center text-sm font-medium shadow-sm">
              <div className="flex items-center gap-2" title="Mosquitto Public">
                <span className={`h-2.5 w-2.5 rounded-full ${brokerStatus.b1 ? 'bg-green-500' : 'bg-red-500'}`}></span>
                <span className="text-neutral-300 hidden sm:inline">B1</span>
              </div>
              <div className="w-px h-4 bg-neutral-700"></div>
              <div className="flex items-center gap-2" title="Flespi">
                <span className={`h-2.5 w-2.5 rounded-full ${brokerStatus.b2 ? 'bg-green-500' : 'bg-red-500'}`}></span>
                <span className="text-neutral-300 hidden sm:inline">B2</span>
              </div>
              <div className="w-px h-4 bg-neutral-700"></div>
              <div className="flex items-center gap-2" title="Mosquitto Auth">
                <span className={`h-2.5 w-2.5 rounded-full ${brokerStatus.b3 ? 'bg-green-500' : 'bg-red-500'}`}></span>
                <span className="text-neutral-300 hidden sm:inline">B3</span>
              </div>
            </div>
          </div>
        </header>

        <div className="grid grid-cols-1 lg:grid-cols-12 gap-6">
          
          {/* Main Controls - Left Column */}
          <div className="lg:col-span-8 flex flex-col gap-6">
            
            {/* Sensor Panel */}
            <div className="grid grid-cols-1 sm:grid-cols-2 gap-4">
              <div className="bg-neutral-900 border border-neutral-800 rounded-3xl p-6 relative overflow-hidden group">
                <div className="absolute top-0 right-0 p-6 opacity-10 group-hover:opacity-20 transition-opacity">
                  <Thermometer className="w-24 h-24 text-orange-500" />
                </div>
                <div className="flex items-center gap-3 mb-6 relative z-10">
                  <div className="p-3 bg-orange-500/10 rounded-2xl">
                    <Thermometer className="w-6 h-6 text-orange-500" />
                  </div>
                  <h3 className="text-neutral-400 font-medium tracking-wide">SUHU</h3>
                </div>
                <div className="flex items-end gap-2 relative z-10">
                  <span className="text-6xl font-semibold text-white tracking-tighter">
                    {sensorData.suhu.toFixed(1)}
                  </span>
                  <span className="text-2xl text-orange-500 font-bold mb-1">°C</span>
                </div>
              </div>

              <div className="bg-neutral-900 border border-neutral-800 rounded-3xl p-6 relative overflow-hidden group">
                <div className="absolute top-0 right-0 p-6 opacity-10 group-hover:opacity-20 transition-opacity">
                  <Droplets className="w-24 h-24 text-orange-500" />
                </div>
                <div className="flex items-center gap-3 mb-6 relative z-10">
                  <div className="p-3 bg-orange-500/10 rounded-2xl">
                    <Droplets className="w-6 h-6 text-orange-500" />
                  </div>
                  <h3 className="text-neutral-400 font-medium tracking-wide">KELEMBAPAN</h3>
                </div>
                <div className="flex items-end gap-2 relative z-10">
                  <span className="text-6xl font-semibold text-white tracking-tighter">
                    {sensorData.kelembapan.toFixed(1)}
                  </span>
                  <span className="text-2xl text-orange-500 font-bold mb-1">%</span>
                </div>
              </div>
            </div>

            {/* Relay Controls */}
            <div className="bg-neutral-900 border border-neutral-800 rounded-3xl p-6">
              <div className="flex items-center justify-between mb-6">
                <h3 className="text-lg font-medium text-white flex items-center gap-2">
                  <Power className="w-5 h-5 text-neutral-400" />
                  Kontrol Relay
                </h3>
                {isAnyPolaActive && (
                  <span className="text-xs bg-orange-500/20 text-orange-400 px-3 py-1 rounded-full font-medium">
                    Dinonaktifkan oleh Pola Aktif
                  </span>
                )}
              </div>
              
              <div className="grid grid-cols-2 sm:grid-cols-4 gap-4">
                {[1, 2, 3, 4].map(id => {
                  const isActive = relayState[id as 1|2|3|4];
                  return (
                    <button
                      key={id}
                      onClick={() => toggleRelay(id as 1|2|3|4)}
                      disabled={isAnyPolaActive}
                      className={`relative flex flex-col items-center justify-center p-6 rounded-2xl border transition-all duration-300
                        ${isAnyPolaActive ? 'opacity-50 cursor-not-allowed border-neutral-800 bg-neutral-950 text-neutral-600' : 
                          isActive 
                            ? 'bg-orange-500/10 border-orange-500 shadow-[0_0_20px_rgba(255,136,0,0.15)] text-white' 
                            : 'bg-neutral-950 border-neutral-800 text-neutral-400 hover:border-neutral-600'}
                      `}
                    >
                      <div className={`w-12 h-12 rounded-full flex items-center justify-center mb-3 transition-colors duration-300
                        ${isActive ? 'bg-orange-500 text-white shadow-[0_0_15px_rgba(255,136,0,0.5)]' : 'bg-neutral-800 text-neutral-500'}
                      `}>
                        <Power className="w-5 h-5" />
                      </div>
                      <span className="font-medium">Relay {id}</span>
                      <span className={`text-xs mt-1 font-semibold ${isActive ? 'text-orange-400' : 'text-neutral-500'}`}>
                        {isActive ? 'ON' : 'OFF'}
                      </span>
                    </button>
                  );
                })}
              </div>
            </div>

            {/* Pattern Controls */}
            <div className="bg-neutral-900 border border-neutral-800 rounded-3xl p-6">
              <h3 className="text-lg font-medium text-white mb-6 flex items-center gap-2">
                <Activity className="w-5 h-5 text-neutral-400" />
                Pola Lampu
              </h3>
              <div className="grid grid-cols-1 sm:grid-cols-2 gap-4">
                <button
                  onClick={() => togglePola(1)}
                  className={`flex items-center justify-between p-4 rounded-xl border transition-all duration-300
                    ${polaState[1] 
                      ? 'bg-orange-500 text-white border-orange-500 shadow-[0_0_20px_rgba(255,136,0,0.2)]' 
                      : 'bg-neutral-950 border-neutral-800 text-neutral-300 hover:border-neutral-600'}
                  `}
                >
                  <span className="font-medium">Pola 1: Kiri ke Kanan</span>
                  <div className={`w-10 h-6 rounded-full p-1 transition-colors duration-300
                    ${polaState[1] ? 'bg-white/20' : 'bg-neutral-800'}
                  `}>
                    <div className={`w-4 h-4 rounded-full bg-white transition-transform duration-300
                      ${polaState[1] ? 'translate-x-4' : 'translate-x-0'}
                    `} />
                  </div>
                </button>
                <button
                  onClick={() => togglePola(2)}
                  className={`flex items-center justify-between p-4 rounded-xl border transition-all duration-300
                    ${polaState[2] 
                      ? 'bg-orange-500 text-white border-orange-500 shadow-[0_0_20px_rgba(255,136,0,0.2)]' 
                      : 'bg-neutral-950 border-neutral-800 text-neutral-300 hover:border-neutral-600'}
                  `}
                >
                  <span className="font-medium">Pola 2: Strobe</span>
                  <div className={`w-10 h-6 rounded-full p-1 transition-colors duration-300
                    ${polaState[2] ? 'bg-white/20' : 'bg-neutral-800'}
                  `}>
                    <div className={`w-4 h-4 rounded-full bg-white transition-transform duration-300
                      ${polaState[2] ? 'translate-x-4' : 'translate-x-0'}
                    `} />
                  </div>
                </button>
              </div>
            </div>

          </div>

          {/* Sidebar - Right Column */}
          <div className="lg:col-span-4 flex flex-col gap-6">
            
            {/* Broker Detailed Status */}
            <div className="bg-neutral-900 border border-neutral-800 rounded-3xl p-6">
              <h3 className="text-lg font-medium text-white mb-6">Status Koneksi</h3>
              <div className="space-y-4">
                <div className="flex flex-col p-3 bg-neutral-950 rounded-xl border border-neutral-800/50 gap-3">
                  <div className="flex items-center justify-between">
                    <div className="flex items-center gap-3">
                      <div className={`p-2 rounded-lg ${brokerStatus.b1 ? 'bg-green-500/10 text-green-500' : 'bg-red-500/10 text-red-500'}`}>
                        {brokerStatus.b1 ? <Wifi className="w-4 h-4" /> : <WifiOff className="w-4 h-4" />}
                      </div>
                      <div>
                        <div className="text-sm font-medium text-white">Mosquitto Public</div>
                        <div className="text-xs text-neutral-500">test.mosquitto.org</div>
                      </div>
                    </div>
                    <span className={`text-xs font-semibold px-2 py-1 rounded-md ${brokerStatus.b1 ? 'bg-green-500/10 text-green-500' : 'bg-red-500/10 text-red-500'}`}>
                      {brokerStatus.b1 ? 'CONNECTED' : 'OFFLINE'}
                    </span>
                  </div>
                  <div className="text-xs text-neutral-400 bg-neutral-900 rounded-lg p-2.5 space-y-1.5 border border-neutral-800 flex flex-col font-mono">
                    <div className="flex gap-2"><span className="text-neutral-500 w-16">Host:</span> <span className="text-neutral-300">test.mosquitto.org</span></div>
                    <div className="flex gap-2"><span className="text-neutral-500 w-16">Port:</span> <span className="text-neutral-300">8080 (WS) / 8081 (WSS)</span></div>
                    <div className="flex gap-2"><span className="text-neutral-500 w-16">Path:</span> <span className="text-neutral-300">/mqtt</span></div>
                    <div className="flex gap-2"><span className="text-neutral-500 w-16">Auth:</span> <span className="text-neutral-300">None</span></div>
                  </div>
                </div>
                
                <div className="flex flex-col p-3 bg-neutral-950 rounded-xl border border-neutral-800/50 gap-3">
                  <div className="flex items-center justify-between">
                    <div className="flex items-center gap-3">
                      <div className={`p-2 rounded-lg ${brokerStatus.b2 ? 'bg-green-500/10 text-green-500' : 'bg-neutral-800 text-neutral-500'}`}>
                        {brokerStatus.b2 ? <Wifi className="w-4 h-4" /> : <WifiOff className="w-4 h-4" />}
                      </div>
                      <div>
                        <div className="text-sm font-medium text-white">Flespi MQTT</div>
                        <div className="text-xs text-neutral-500">mqtt.flespi.io</div>
                      </div>
                    </div>
                    <span className={`text-xs font-semibold px-2 py-1 rounded-md ${brokerStatus.b2 ? 'bg-green-500/10 text-green-500' : 'bg-neutral-800 text-neutral-500'}`}>
                      {brokerStatus.b2 ? 'CONNECTED' : 'DISCONNECTED'}
                    </span>
                  </div>
                  <div className="text-xs text-neutral-400 bg-neutral-900 rounded-lg p-2.5 space-y-1.5 border border-neutral-800 flex flex-col font-mono">
                    <div className="flex gap-2"><span className="text-neutral-500 w-16">Host:</span> <span className="text-neutral-300">mqtt.flespi.io</span></div>
                    <div className="flex gap-2"><span className="text-neutral-500 w-16">Port:</span> <span className="text-neutral-300">80</span></div>
                    <div className="flex gap-2"><span className="text-neutral-500 w-16">User:</span> <span className="text-neutral-300 break-all">*** (Hardcoded)</span></div>
                    <div className="flex gap-2"><span className="text-neutral-500 w-16">Pass:</span> <span className="text-neutral-300">"" (Empty)</span></div>
                  </div>
                </div>

                <div className="flex flex-col p-3 bg-neutral-950 rounded-xl border border-neutral-800/50 gap-3">
                  <div className="flex items-center justify-between">
                    <div className="flex items-center gap-3">
                      <div className={`p-2 rounded-lg ${brokerStatus.b3 ? 'bg-green-500/10 text-green-500' : 'bg-red-500/10 text-red-500'}`}>
                        {brokerStatus.b3 ? <Wifi className="w-4 h-4" /> : <WifiOff className="w-4 h-4" />}
                      </div>
                      <div>
                        <div className="text-sm font-medium text-white">Mosquitto Auth</div>
                        <div className="text-xs text-neutral-500">test.mosquitto.org (rw)</div>
                      </div>
                    </div>
                    <span className={`text-xs font-semibold px-2 py-1 rounded-md ${brokerStatus.b3 ? 'bg-green-500/10 text-green-500' : 'bg-red-500/10 text-red-500'}`}>
                      {brokerStatus.b3 ? 'CONNECTED' : 'OFFLINE'}
                    </span>
                  </div>
                  <div className="text-xs text-neutral-400 bg-neutral-900 rounded-lg p-2.5 space-y-1.5 border border-neutral-800 flex flex-col font-mono">
                    <div className="flex gap-2"><span className="text-neutral-500 w-16">Host:</span> <span className="text-neutral-300">test.mosquitto.org</span></div>
                    <div className="flex gap-2"><span className="text-neutral-500 w-16">Port:</span> <span className="text-neutral-300">8080 (WS) / 8081 (WSS)</span></div>
                    <div className="flex gap-2"><span className="text-neutral-500 w-16">Path:</span> <span className="text-neutral-300">/mqtt</span></div>
                    <div className="flex gap-2"><span className="text-neutral-500 w-16">User:</span> <span className="text-neutral-300">rw</span></div>
                    <div className="flex gap-2"><span className="text-neutral-500 w-16">Pass:</span> <span className="text-neutral-300">readwrite</span></div>
                  </div>
                </div>
              </div>
            </div>

            {/* Activity Log */}
            <div className="bg-neutral-900 border border-neutral-800 rounded-3xl p-6 flex-1 flex flex-col min-h-[300px]">
              <h3 className="text-lg font-medium text-white mb-4 flex items-center justify-between">
                <span>Log Aktivitas</span>
                <span className="text-xs font-normal text-neutral-500 bg-neutral-800 py-1 px-2 rounded-md">Live</span>
              </h3>
              <div className="bg-neutral-950 rounded-xl border border-neutral-800/50 p-4 flex-1 overflow-y-auto font-mono text-xs space-y-2 h-[250px]">
                {logs.length === 0 ? (
                  <div className="text-neutral-600 italic h-full flex items-center justify-center">Belum ada aktivitas</div>
                ) : (
                  logs.map(log => (
                    <div key={log.id} className="flex gap-3 leading-relaxed border-b border-neutral-900 pb-2">
                      <span className="text-neutral-500 shrink-0">[{log.time}]</span>
                      <span className={`
                        ${log.type === 'in' ? 'text-green-400' : ''}
                        ${log.type === 'out' ? 'text-orange-400' : ''}
                        ${log.type === 'info' ? 'text-blue-400' : ''}
                        break-all
                      `}>
                        {log.type === 'out' && '→ '}
                        {log.type === 'in' && '← '}
                        {log.text}
                      </span>
                    </div>
                  ))
                )}
              </div>
            </div>

          </div>
        </div>
      </div>

      {/* Floating Microphone Area */}
      <div className="fixed bottom-0 left-0 right-0 p-6 flex flex-col items-center pointer-events-none z-50">
        <div className="pointer-events-auto flex flex-col items-center gap-3">
          {/* Recognized Text Bubble */}
          <div className={`transition-all duration-500 ease-out transform
            ${recognizedText && isListening ? 'translate-y-0 opacity-100' : 'translate-y-4 opacity-0 pointer-events-none'}
          `}>
             <div className="bg-neutral-800/90 backdrop-blur-md text-white px-6 py-3 rounded-full border border-neutral-700 shadow-xl max-w-sm text-center">
                <span className="text-sm font-medium">"{recognizedText}"</span>
             </div>
          </div>

          {/* Mic Button */}
          <button
            onClick={() => setIsListening(!isListening)}
            className={`w-16 h-16 rounded-full flex items-center justify-center transition-all duration-300 shadow-2xl relative
              ${isListening 
                ? 'bg-orange-500 text-white hover:bg-orange-600 hover:scale-105' 
                : 'bg-neutral-800 text-neutral-400 border border-neutral-700 hover:bg-neutral-700 hover:text-white'}
            `}
          >
            {isListening && (
              <span className="absolute inset-0 rounded-full animate-ping bg-orange-500/40"></span>
            )}
            {isListening ? <Mic className="w-7 h-7 relative z-10" /> : <MicOff className="w-6 h-6" />}
          </button>
          
          <span className={`text-xs font-semibold px-3 py-1 rounded-full transition-colors ${isListening ? 'text-orange-500 bg-orange-500/10' : 'text-neutral-500 bg-neutral-800'}`}>
            {isListening ? 'Mendengarkan...' : 'Voice Command Off'}
          </span>
        </div>
      </div>
      
    </div>
  );
}
