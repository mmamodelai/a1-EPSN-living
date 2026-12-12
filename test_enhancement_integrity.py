import os, pathlib, tempfile, unittest
import pandas as pd
from enhance_fighter_profiles import enhance_fighter_profiles
class EnhancementIntegrityTests(unittest.TestCase):
 def test_preserves_measurements_and_does_not_invent_rates_or_defense(self):
  with tempfile.TemporaryDirectory() as tmp:
   old=os.getcwd();os.chdir(tmp)
   try:
    pathlib.Path('data').mkdir()
    pd.DataFrame([{'Name':'A','Fight':3,'Striking ac':65,'Sig_Str_Landed_Per_Min':'2.5','Sig_Str_Defense':'60'},{'Name':'B','Fight':2,'Striking ac':50}]).to_csv('data/fighter_profiles.csv',index=False)
    for n in ['striking','clinch','ground']:pd.DataFrame({'Fighter':['A']}).to_csv('data/'+n+'_data_living.csv',index=False)
    enhance_fighter_profiles();r=pd.read_csv('data/enhanced_fighter_profiles.csv')
    self.assertEqual(r.loc[0,'Sig_Str_Landed_Per_Min'],2.5);self.assertEqual(r.loc[0,'Sig_Str_Defense'],60)
    self.assertTrue(pd.isna(r.loc[1,'Sig_Str_Landed_Per_Min']));self.assertTrue(pd.isna(r.loc[1,'Sig_Str_Defense']))
   finally:os.chdir(old)
 def test_missing_fields_accepts_text_in_previously_empty_column(self):
  from unittest.mock import patch
  import extract_missing_fields as m
  with tempfile.TemporaryDirectory() as tmp:
   old=os.getcwd();os.chdir(tmp)
   try:
    pathlib.Path('data/FighterHTMLs').mkdir(parents=True)
    pathlib.Path('data/FighterHTMLs/A.html').write_text('<html></html>')
    pd.DataFrame([{'Name':'A','Stance':float('nan')}]).to_csv('data/fighter_profiles.csv',index=False)
    with patch.object(m,'extract_personal_info_from_html',return_value={'Stance':'Orthodox'}), patch.object(m,'extract_advanced_stats_from_living_docs',return_value={}), patch.object(m,'extract_fight_history_details',return_value={}):
     r=m.enhance_fighter_profiles_with_missing_fields()
    self.assertEqual(r.loc[0,'Stance'],'Orthodox')
   finally:os.chdir(old)
if __name__=='__main__':unittest.main()
