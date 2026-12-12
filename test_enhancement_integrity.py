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
if __name__=='__main__':unittest.main()
