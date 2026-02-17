import csv
import re
import os

def parse_english_txt(filepath):
    """Returns a dict mapping domain -> rank (as int)"""
    domain_ranks = {}
    if not os.path.exists(filepath):
        print(f"File not found: {filepath}")
        return domain_ranks
        
    with open(filepath, 'r') as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            
            parts = line.split()
            if not parts[0].isdigit():
                 continue 
            
            rank = int(parts[0])
            
            # Extract domains (looking for dots, ignoring metrics)
            domains_on_line = []
            for p in parts[1:]: # Skip rank
                # Clean up punctuation attached to words if any, though split() usually handles space
                # Check if it looks like a domain
                if '.' in p and not re.search(r'\d+M', p) and not re.search(r'\d+%', p) and not p == '+':
                     domains_on_line.append(p.strip(',')) # remove trailing comma if present

            for d in domains_on_line:
                domain_ranks[d] = rank

    return domain_ranks

def parse_worldwide_csv(filepath):
    """Returns a dict mapping domain -> rank (as int, implied by order)"""
    domain_ranks = {}
    if not os.path.exists(filepath):
        print(f"File not found: {filepath}")
        return domain_ranks
        
    with open(filepath, 'r') as f:
        reader = csv.reader(f)
        try:
            header = next(reader)
        except StopIteration:
            return domain_ranks

        rank_counter = 1
        for row in reader:
            if not row:
                continue
            
            domain_entry = row[0]
            current_domains = []
            if "+" in domain_entry:
                sub_domains = domain_entry.split("+")
                for d in sub_domains:
                    current_domains.append(d.strip())
            else:
                current_domains.append(domain_entry.strip())
            
            for d in current_domains:
                domain_ranks[d] = rank_counter
            
            rank_counter += 1
            
    return domain_ranks

def parse_usa_txt(filepath):
    """Returns a dict mapping domain -> rank (as int)"""
    return parse_english_txt(filepath) # Re-use the same parser as format is identical

def main():
    txt_file = 'top_50_english_language.txt'
    csv_file = 'top_50_worldwide.csv'
    usa_file = 'top_50_USA.txt'
    output_file = 'deduplicated_domains.csv'

    ranks_english = parse_english_txt(txt_file)
    ranks_worldwide = parse_worldwide_csv(csv_file)
    ranks_usa = parse_usa_txt(usa_file)

    # Union of all unique domains
    all_domains = set(ranks_english.keys()).union(set(ranks_worldwide.keys())).union(set(ranks_usa.keys()))
    
    # Filter valid domains
    valid_domains = []
    for d in all_domains:
        d_clean = d.strip().strip('.,')
        if d_clean and '.' in d_clean:
            valid_domains.append(d_clean)
            
    sorted_domains = sorted(list(set(valid_domains)))

    with open(output_file, 'w', newline='') as f:
        writer = csv.writer(f)
        writer.writerow(['domain', 'rank'])
        for d in sorted_domains:
            r_eng = ranks_english.get(d, '')
            r_world = ranks_worldwide.get(d, '')
            r_usa = ranks_usa.get(d, '')
            
            # Priority: USA > English > Worldwide
            final_rank = ''
            if r_usa:
                final_rank = r_usa
            elif r_eng:
                final_rank = r_eng
            elif r_world:
                final_rank = r_world
                
            writer.writerow([d, final_rank])

    print(f"Extracted {len(sorted_domains)} unique domains to {output_file}")
    print("Columns: domain, rank")

if __name__ == "__main__":
    main()
