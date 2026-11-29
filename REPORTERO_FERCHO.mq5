//+------------------------------------------------------------------+
//|                                             REPORTERO_FERCHO.mq5 |
//|  v2.2 29-nov-2026 · Servicio de SOLO LECTURA. Envia a la web     |
//|  bots-fernando (Cloudflare) balance, posiciones abiertas y        |
//|  operaciones cerradas SOLO CUANDO SE PIDE desde la app (boton     |
//|  Actualizar) o en el barrido automatico diario de las 05:00 Lima. |
//|  Cada 60 s solo pregunta "¿hay pedido?" (no escribe nada en      |
//|  Cloudflare). No abre, no cierra ni modifica nada.                |
//|  v2.2: tambien envia que bot (EA) esta puesto en cada grafico   |
//|  abierto y si el trading algoritmico esta encendido.            |
//|  Requisitos: Herramientas > Opciones > Asesores Expertos >        |
//|  "Permitir WebRequest para las URL" con la direccion de la web.   |
//|  Se arranca en Navegador > Servicios > clic derecho > Agregar.    |
//+------------------------------------------------------------------+
#property service
#property copyright "Fernando"
#property version   "2.20"

input string InpUrl       = "https://bots-fernando.fernandocasas1995.workers.dev/api/ingest"; // Direccion de la web (/api/ingest)
input string InpClave     = "";        // Clave de ingesta (la misma que CLAVE_INGESTA en Cloudflare)
input string InpBroker    = "";        // Nombre corto del broker (vacio = el de la cuenta)
input int    InpSegPregunta   = 60;        // Cada cuantos segundos pregunta si hay pedido
input int    InpDiasPrimero = 120;     // Primer envio: dias de historial
input int    InpDiasMargen   = 2;       // Envios siguientes: dias extra de margen (lo repetido no se vuelve a guardar)
input double InpCapital   = 0.0;       // Capital inicial (0 = primer deposito del historial)

string Esc(string s)
  {
   StringReplace(s, "\\", "\\\\"); StringReplace(s, "\"", "\\\""); StringReplace(s, "\n", " "); StringReplace(s, "\r", " ");
   return(s);
  }
string Num(const double v, const int d = 2) { return(DoubleToString(v, d)); }
string Fecha(const datetime t) { string s = TimeToString(t, TIME_DATE | TIME_SECONDS); StringReplace(s, ".", "-"); return(s); }

double CapitalInicial()
  {
   if(InpCapital > 0.0) return(InpCapital);
   if(!HistorySelect(0, TimeCurrent() + 86400)) return(0.0);
   for(int i = 0; i < HistoryDealsTotal(); i++)
     {
      ulong tk = HistoryDealGetTicket(i);
      if(tk == 0 || HistoryDealGetInteger(tk, DEAL_TYPE) != DEAL_TYPE_BALANCE) continue;
      double v = HistoryDealGetDouble(tk, DEAL_PROFIT);
      if(v > 0.0) return(v);
     }
   return(0.0);
  }

string Paquete(const int dias)
  {
   string broker = (InpBroker != "") ? InpBroker : AccountInfoString(ACCOUNT_COMPANY);
   bool   real   = (AccountInfoInteger(ACCOUNT_TRADE_MODE) == ACCOUNT_TRADE_MODE_REAL);
   double cap    = CapitalInicial();
   string j = "{\"cuenta\":{\"broker\":\"" + Esc(broker) + "\",\"login\":" + IntegerToString(AccountInfoInteger(ACCOUNT_LOGIN)) +
              ",\"servidor\":\"" + Esc(AccountInfoString(ACCOUNT_SERVER)) + "\",\"real\":" + (real ? "true" : "false") +
              ",\"moneda\":\"" + AccountInfoString(ACCOUNT_CURRENCY) + "\",\"capital_inicial\":" + (cap > 0.0 ? Num(cap) : "null") +
              ",\"balance\":" + Num(AccountInfoDouble(ACCOUNT_BALANCE)) + ",\"equidad\":" + Num(AccountInfoDouble(ACCOUNT_EQUITY)) + "}";
   // operaciones (deals) de los ultimos 'dias'
   j += ",\"deals\":[";
   bool primero = true;
   if(HistorySelect(TimeCurrent() - (datetime)dias * 86400, TimeCurrent() + 86400))
      for(int i = 0; i < HistoryDealsTotal(); i++)
        {
         ulong tk = HistoryDealGetTicket(i);
         if(tk == 0) continue;
         long tipo = HistoryDealGetInteger(tk, DEAL_TYPE);
         if(tipo != DEAL_TYPE_BUY && tipo != DEAL_TYPE_SELL) continue;
         j += (primero ? "" : ",") + "{\"ticket\":" + IntegerToString((long)tk) +
              ",\"posicion\":" + IntegerToString(HistoryDealGetInteger(tk, DEAL_POSITION_ID)) +
              ",\"tiempo\":\"" + Fecha((datetime)HistoryDealGetInteger(tk, DEAL_TIME)) + "\"" +
              ",\"simbolo\":\"" + Esc(HistoryDealGetString(tk, DEAL_SYMBOL)) + "\"" +
              ",\"tipo\":" + IntegerToString(tipo) + ",\"entrada\":" + IntegerToString(HistoryDealGetInteger(tk, DEAL_ENTRY)) +
              ",\"volumen\":" + Num(HistoryDealGetDouble(tk, DEAL_VOLUME)) + ",\"precio\":" + Num(HistoryDealGetDouble(tk, DEAL_PRICE), 5) +
              ",\"profit\":" + Num(HistoryDealGetDouble(tk, DEAL_PROFIT)) + ",\"swap\":" + Num(HistoryDealGetDouble(tk, DEAL_SWAP)) +
              ",\"comision\":" + Num(HistoryDealGetDouble(tk, DEAL_COMMISSION)) + ",\"fee\":" + Num(HistoryDealGetDouble(tk, DEAL_FEE)) +
              ",\"magic\":" + IntegerToString(HistoryDealGetInteger(tk, DEAL_MAGIC)) +
              ",\"comentario\":\"" + Esc(HistoryDealGetString(tk, DEAL_COMMENT)) + "\"}";
         primero = false;
        }
   j += "],\"posiciones\":[";
   primero = true;
   for(int i = 0; i < PositionsTotal(); i++)
     {
      ulong tk = PositionGetTicket(i);
      if(tk == 0) continue;
      j += (primero ? "" : ",") + "{\"ticket\":" + IntegerToString((long)tk) +
           ",\"simbolo\":\"" + Esc(PositionGetString(POSITION_SYMBOL)) + "\",\"tipo\":" + IntegerToString(PositionGetInteger(POSITION_TYPE)) +
           ",\"volumen\":" + Num(PositionGetDouble(POSITION_VOLUME)) + ",\"precio\":" + Num(PositionGetDouble(POSITION_PRICE_OPEN), 5) +
           ",\"sl\":" + Num(PositionGetDouble(POSITION_SL), 5) + ",\"tp\":" + Num(PositionGetDouble(POSITION_TP), 5) +
           ",\"profit\":" + Num(PositionGetDouble(POSITION_PROFIT)) + ",\"swap\":" + Num(PositionGetDouble(POSITION_SWAP)) +
           ",\"magic\":" + IntegerToString(PositionGetInteger(POSITION_MAGIC)) +
           ",\"tiempo\":\"" + Fecha((datetime)PositionGetInteger(POSITION_TIME)) + "\"}";
      primero = false;
     }
   j += "]";
   // bots puestos en los graficos abiertos (aunque no tengan operaciones)
   int graficos = 0; string bots = ""; primero = true;
   long id = ChartFirst();
   while(id >= 0 && graficos < 300)
     {
      graficos++;
      string ea = ChartGetString(id, CHART_EXPERT_NAME);
      if(ea != "")
        {
         bots += (primero ? "" : ",") + "{\"grafico\":" + IntegerToString(id) + ",\"ea\":\"" + Esc(ea) + "\",\"simbolo\":\"" + Esc(ChartSymbol(id)) +
                 "\",\"tf\":\"" + StringSubstr(EnumToString(ChartPeriod(id)), 7) + "\"}";
         primero = false;
        }
      id = ChartNext(id);
     }
   j += ",\"terminal\":{\"algo\":" + (TerminalInfoInteger(TERMINAL_TRADE_ALLOWED) ? "true" : "false") + ",\"graficos\":" + IntegerToString(graficos) +
        ",\"nombre\":\"" + Esc(TerminalInfoString(TERMINAL_NAME)) + "\"},\"bots_activos\":[" + bots + "]}";
   return(j);
  }

bool Enviar(const string cuerpo)
  {
   char datos[], resp[];
   string cab_resp;
   StringToCharArray(cuerpo, datos, 0, StringLen(cuerpo), CP_UTF8);
   string cab = "Content-Type: application/json\r\nX-Clave: " + InpClave + "\r\n";
   ResetLastError();
   int code = WebRequest("POST", InpUrl, cab, 15000, datos, resp, cab_resp);
   if(code == -1)
     {
      PrintFormat("REPORTERO: no se pudo enviar (error %d). Revisa que la URL este permitida en Herramientas > Opciones > Asesores Expertos.", GetLastError());
      return(false);
     }
   string txt = CharArrayToString(resp, 0, WHOLE_ARRAY, CP_UTF8);
   if(code != 200) { PrintFormat("REPORTERO: la web respondio %d: %s", code, txt); return(false); }
   PrintFormat("REPORTERO: enviado (%d bytes) -> %s", StringLen(cuerpo), txt);
   return(true);
  }

// sin clave: deja el paquete en MQL5\Files\REPORTERO_FERCHO.json (no envia nada a internet)
bool Guardar(const string cuerpo)
  {
   int h = FileOpen("REPORTERO_FERCHO.json", FILE_WRITE | FILE_BIN);
   if(h == INVALID_HANDLE) { PrintFormat("REPORTERO: no se pudo escribir el archivo (error %d)", GetLastError()); return(false); }
   uchar b[];
   int n = StringToCharArray(cuerpo, b, 0, StringLen(cuerpo), CP_UTF8);
   FileWriteArray(h, b, 0, n);
   FileClose(h);
   PrintFormat("REPORTERO: sin clave -> guardado en Files\\REPORTERO_FERCHO.json (%d bytes)", n);
   return(true);
  }

// pregunta a la web si hay un pedido de datos; devuelve la marca de tiempo del pedido ("" si no hay o falla)
string LeerPedido()
  {
   string url = InpUrl; StringReplace(url, "/api/ingest", "/api/pedido");
   char datos[], resp[]; string cab_resp;
   ResetLastError();
   int code = WebRequest("GET", url, "", 15000, datos, resp, cab_resp);
   if(code != 200) return("");
   string txt = CharArrayToString(resp, 0, WHOLE_ARRAY, CP_UTF8);
   int i = StringFind(txt, "\"pedido\":\"");
   if(i < 0) return("");
   i += 10;
   int j = StringFind(txt, "\"", i);
   return(j > i ? StringSubstr(txt, i, j - i) : "");
  }

void OnStart()
  {
   if(InpClave == "")
     {
      Print("REPORTERO: sin clave de ingesta: solo guarda el archivo local, no envia nada.");
      while(!IsStopped()) { Guardar(Paquete(InpDiasPrimero)); for(int s = 0; s < 600 && !IsStopped(); s++) Sleep(1000); }
      return;
     }
   string atendido = "";          // ultimo pedido ya respondido
   datetime ultimoEnvio = 0;      // para mandar solo lo nuevo
   bool arranque = true;          // al arrancar se envia una vez el historial completo
   while(!IsStopped())
     {
      if(TerminalInfoInteger(TERMINAL_CONNECTED))
        {
         string p = LeerPedido();
         if(arranque || (p != "" && p != atendido))
           {
            int dias = InpDiasPrimero;
            if(ultimoEnvio > 0) dias = (int)MathCeil((double)(TimeCurrent() - ultimoEnvio) / 86400.0) + InpDiasMargen;
            if(Enviar(Paquete(MathMin(dias, InpDiasPrimero))))
              {
               atendido = p; ultimoEnvio = TimeCurrent(); arranque = false;
               if(p != "") PrintFormat("REPORTERO: pedido %s atendido", p);
              }
           }
        }
      for(int s = 0; s < MathMax(InpSegPregunta, 15) && !IsStopped(); s++) Sleep(1000);
     }
  }
