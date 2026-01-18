import os
import re
import json
import argparse
from datetime import datetime, timedelta

# ---------- Helpers ----------
def hex_to_datetime(hex_str):
    """
    Converte uma string hex (ex: 0x00000155bfecef80) para datetime em São Paulo (UTC-3)
    Retorna string no formato "YYYY-MM-DD HH:MM:SS" ou "" se inválido.
    """
    if not hex_str:
        return ""
    try:
        # limpa prefixo 0x se houver
        h = hex_str.lower().strip()
        if h.startswith("0x"):
            h = h[2:]
        millis = int(h, 16)
        # O valor é em milissegundos desde 1970, como em Java Timestamp
        dt_utc = datetime.utcfromtimestamp(millis / 1000.0)
        # Assumindo que o timestamp original era UTC e convertendo para UTC-3 (São Paulo)
        dt_sp = dt_utc - timedelta(hours=3)
        return dt_sp.strftime("%Y-%m-%d %H:%M:%S")
    except Exception:
        return ""

def safe_first(lst, i):
    """Retorna o elemento i da lista se existir, senão retorna string vazia."""
    return lst[i] if i < len(lst) else ""

def extract_all(pattern, text, flags=0):
    """Extrai todas as ocorrências de um padrão regex."""
    return re.findall(pattern, text, flags)

# ---------- Extração de um dump ----------
def process_dump(file_path):
    """
    Extrai todos os eventos de um único arquivo de dump.
    """
    with open(file_path, "r", encoding="utf-8", errors="ignore") as f:
        text = f.read()

    # Valores "globais" (que costumam aparecer uma vez por dump)
    nome_matches = extract_all(r"\.Nome_Std[\s\S]*?Value\s*-\s*([A-ZÀ-Ú' \-]+)", text)
    if not nome_matches:
        nome_matches = extract_all(r"Value\s*-\s*([A-ZÀ-Ú' \-]{3,})", text)
    nome_val = nome_matches[0].strip().strip(" -") if nome_matches else ""

    cartao_matches = extract_all(r"\.CartaoDefinitivo[\s\S]*?Value\s*-\s*([0-9]+)", text)
    cartao_val = cartao_matches[0] if cartao_matches else ""

    localid = re.search(r"@LocalID=([0-9A-Za-z\-\_]+)", text)
    objectid = re.search(r"@ObjectId=(\d+)", text)
    systemcode = re.search(r"@SystemCode=([A-Z0-9\-\_]+)", text)
    origem_dtobito = extract_all(r"\.OrigemDtObito[\s\S]*?Value\s*-\s*([A-Z0-9\-\_]+)", text)

    localid_val = localid.group(1) if localid else ""
    objectid_val = objectid.group(1) if objectid else ""
    systemcode_val = systemcode.group(1) if systemcode else ""
    origem_dtobito_val = origem_dtobito[0] if origem_dtobito else ""

    # Valores que podem ocorrer múltiplas vezes (listas)
    vivo_list = extract_all(r"\.Vivo[\s\S]*?Value\s*-\s*(true|false)", text, re.IGNORECASE)
    obito_list = extract_all(r"\.DtObito[\s\S]*?Contents\s*-\s*(0x[0-9a-fA-F]+)", text)
    notif_list = extract_all(r"\.DtNotificacao[\s\S]*?Contents\s*-\s*(0x[0-9a-fA-F]+)", text)
    update_time_list = extract_all(r"\.UpdateDateTime[\s\S]*?Contents\s*-\s*(0x[0-9a-fA-F]+)", text)
    atual_list = extract_all(r"\.(DtAtualizacao|DtAlteracao)[\s\S]*?Contents\s*-\s*(0x[0-9a-fA-F]+)", text)
    update_user_list = extract_all(r"\.UpdateUser[\s\S]*?Value\s*-\s*([A-Z0-9\.\-]+)", text)
    revision_list = extract_all(r"\.RevisionNumber[\s\S]*?Value\s*-\s*(\d+)", text)
    cartao_list = cartao_matches
    grau_list = extract_all(r"\.GrauQualidade[\s\S]*?Value\s*-\s*(\d+)", text)
    uf_list = extract_all(r"\.UFResidencia[\s\S]*?Value\s*-\s*([A-Z]{2})", text)
    
    cns_list = extract_all(r"CNS\[.*?\]\.\*|numeroCNS.*?-\s*([0-9]+)", text)
    nomepai = extract_all(r"\.NomePai_Std[\s\S]*?Value\s*-\s*([A-ZÀ-Ú' \-]+)", text)
    nomemae = extract_all(r"\.NomeMae_Std[\s\S]*?Value\s*-\s*([A-ZÀ-Ú' \-]+)", text)

    # Normalize counts and determine how many event-rows to create for this dump:
    total_events = max(len(vivo_list), len(obito_list), len(notif_list), len(update_time_list), len(atual_list), 1)

    events = []
    for i in range(total_events):
        vivo_val = safe_first(vivo_list, i)
        hex_obito = safe_first(obito_list, i)
        hex_notif = safe_first(notif_list, i)
        hex_update = safe_first(update_time_list, i)
        
        # O resultado do regex de atual_list é uma tupla (nome_campo, valor_hex)
        atual_match = safe_first(atual_list, i)
        hex_atual = atual_match[1] if isinstance(atual_match, tuple) and len(atual_match) > 1 else ""

        dt_obito = hex_to_datetime(hex_obito) if hex_obito else ""
        dt_notif = hex_to_datetime(hex_notif) if hex_notif else ""
        dt_update = hex_to_datetime(hex_update) if hex_update else ""
        dt_atual = hex_to_datetime(hex_atual) if hex_atual else ""

        event = {
            "ArquivoOrigem": os.path.basename(file_path),
            "Paciente": nome_val,
            "CartaoDefinitivo": cartao_val or safe_first(cartao_list, i),
            "LocalID": localid_val,
            "ObjectId": objectid_val,
            "SystemCode": systemcode_val,
            "OrigemDtObito": origem_dtobito_val,
            "Vivo": vivo_val.lower() if isinstance(vivo_val, str) else vivo_val,
            "HexDataObito": hex_obito,
            "DataObito": dt_obito,
            "HexDataNotificacao": hex_notif,
            "DataNotificacao": dt_notif,
            "HexUpdateDateTime": hex_update,
            "UpdateDateTime": dt_update,
            "HexDataAtualizacao": hex_atual,
            "DataAtualizacao": dt_atual,
            # Propagação de dados: se o i-ésimo valor não existir, usa o último encontrado
            "UpdateUser": safe_first(update_user_list, i) or (update_user_list[-1] if update_user_list else ""),
            "RevisionNumber": safe_first(revision_list, i) or (revision_list[-1] if revision_list else ""),
            "GrauQualidade": safe_first(grau_list, i) or (grau_list[-1] if grau_list else ""),
            "UFResidencia": safe_first(uf_list, i) or (uf_list[-1] if uf_list else ""),
            "NomePai": nomepai[0] if nomepai else "",
            "NomeMae": nomemae[0] if nomemae else "",
            # campo auxiliar para ordenação / decisões posteriores
            "_EventDateCandidate": dt_update or dt_atual or dt_notif or dt_obito or ""
        }
        events.append(event)

    return events

# ---------- Pós-processamento: preencher, classificar e detectar tipo de evento ----------
def merge_and_enrich(events):
    """
    Recebe lista de eventos (todos arquivos) e:
    - agrupa por "identidade" lógica (Paciente, CartaoDefinitivo)
    - ordena por data do evento
    - detecta TipoEvento para cada evento
    - propaga GrauQualidade e UFResidencia
    """
    
    # 1) agrupar por "identidade" lógica: chave = (Paciente, CartaoDefinitivo)
    grouped = {}
    for e in events:
        key = (e.get("Paciente","").strip(), e.get("CartaoDefinitivo","").strip())
        grouped.setdefault(key, []).append(e)

    output = []
    # 2) para cada grupo, ordenar por _EventDateCandidate
    for key, evs in grouped.items():
        def sort_key(ev):
            d = ev.get("_EventDateCandidate","")
            if not d:
                return datetime.max
            try:
                return datetime.strptime(d, "%Y-%m-%d %H:%M:%S")
            except Exception:
                return datetime.max
        evs_sorted = sorted(evs, key=sort_key)

        # 3) Propagar GrauQualidade e UFResidencia (preencher vazios com o valor do evento anterior)
        last_grau = ""
        last_uf = ""
        for ev in evs_sorted:
            if ev.get("GrauQualidade"):
                last_grau = ev["GrauQualidade"]
            else:
                ev["GrauQualidade"] = last_grau

            if ev.get("UFResidencia"):
                last_uf = ev["UFResidencia"]
            else:
                ev["UFResidencia"] = last_uf

        # 4) varrer para detectar tipo de evento
        had_obito_before = False
        for idx, ev in enumerate(evs_sorted):
            tipo = "OUTRO"
            has_obito = bool(ev.get("DataObito"))
            vivo = ev.get("Vivo","").lower() if ev.get("Vivo") else ""
            has_update = bool(ev.get("UpdateDateTime")) or bool(ev.get("DataAtualizacao"))
            has_revision = bool(ev.get("RevisionNumber"))
            
            # OBITO detection
            if has_obito or (vivo == "false"):
                tipo = "OBITO"
                had_obito_before = True
            # REABERTURA detection (só se não for OBITO)
            elif vivo == "true" and had_obito_before:
                tipo = "REABERTURA"
            # REVISAO detection (só se não for OBITO ou REABERTURA)
            elif has_revision:
                tipo = "REVISAO"
            # ATUALIZACAO detection (só se não for OBITO, REABERTURA ou REVISAO)
            elif has_update:
                tipo = "ATUALIZACAO"
            else:
                # CADASTRO: primeiro evento para o paciente (se nenhum dos acima)
                if idx == 0:
                    tipo = "CADASTRO"
                else:
                    tipo = "OUTRO"

            # Determine a "DataEvento" to present in JSON:
            dataevento = ev.get("UpdateDateTime") or ev.get("DataAtualizacao") or ev.get("DataNotificacao") or ev.get("DataObito") or ev.get("_EventDateCandidate") or ""

            ev["TipoEvento"] = tipo
            ev["DataEvento"] = dataevento
            
            output.append(ev)

    # 5) Ordenar o output final por Paciente, Cartao, DataEvento
    def out_sort_key(row):
        p = row.get("Paciente","")
        c = row.get("CartaoDefinitivo","")
        d = row.get("DataEvento","")
        try:
            dt = datetime.strptime(d, "%Y-%m-%d %H:%M:%S") if d else datetime.max
        except:
            dt = datetime.max
        return (p, c, dt)
    
    return sorted(output, key=out_sort_key)


# ---------- Main ----------
def main():
    parser = argparse.ArgumentParser(description="Extrai eventos de dumps (.txt) e gera um JSON consolidado e enriquecido.")
    parser.add_argument("folder_path", help="Caminho da pasta contendo os dumps (.txt).")
    args = parser.parse_args()
    
    folder = args.folder_path
    
    if not os.path.isdir(folder):
        print(f"Erro: Caminho inválido. Pasta '{folder}' não encontrada.")
        return

    print(f"=== Extrator de dumps para JSON - v4 ===")
    print(f"Processando dumps na pasta: {folder}")

    all_events = []
    files = [f for f in os.listdir(folder) if f.lower().endswith(".txt")]
    
    if not files:
        print("Nenhum arquivo .txt encontrado na pasta.")
        return

    for f in files:
        path = os.path.join(folder, f)
        evs = process_dump(path)
        all_events.extend(evs)
        print(f"Processado {f} -> {len(evs)} evento(s) extraído(s)")

    # Pós-processamento: Agrupar, ordenar, enriquecer e classificar eventos
    enriched = merge_and_enrich(all_events)

    # --- Saída JSON ---
    out_path = os.path.join(folder, "resultado_consolidado.json")
    
    # A estrutura JSON será uma lista de todos os eventos enriquecidos
    
    with open(out_path, "w", encoding="utf-8") as jsonf:
        json.dump(enriched, jsonf, indent=4, ensure_ascii=False)

    print(f"\nConcluído. JSON gerado em: {out_path}")
    print(f"Total de eventos no JSON: {len(enriched)}")

if __name__ == "__main__":
    main()

