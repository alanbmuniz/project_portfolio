
$ExportPath = "C:\temp"
$FormatedDate = get-date -Format "yyyy-MM-dd"

#Exporta Grupos
#$ADGroups = Get-ADGroup -Filter * -Properties Description, GroupCategory, GroupScope, Modified 
$ADGroups = Get-ADGroup -Filter {Name -like "*"} -Properties *
$ADGroups |Export-Csv -Path ($ExportPath + "\ADGroup_$FormatedDate.csv") -Delimiter ";" -NoTypeInformation;

#Exporta Membros de Grupos
$ADGroups|Get-ADGroupMember | Select-Object -Property @{n="UserName";e={$_.sAMAccountName}}, @{n="GroupName";e={$ADGroups.SamAccountName}} |Export-Csv -Path "$ExportPath\ADGroupMember_$FormatedDate.csv" -Delimiter ";" -NoTypeInformation;

#Exporta contas de usuários
Get-ADUser -Filter * -Properties Company, SamAccountName, Name, fax, office, Department, Title, wWWHomePage, Enabled, Created, Modified, LastLogonDate, PasswordNeverExpires, PasswordExpired, PasswordLastSet, Canonicalname, userAccountControl, AccountExpirationDate |Export-Csv -Path "$ExportPath\ADUser_$FormatedDate.csv" -Delimiter ";" -NoTypeInformation;

#Exporta contas de serviços
Get-ADServiceAccount -Filter * -Properties * |Export-Csv -Path "$ExportPath\ADServiceAccount_$FormatedDate.csv" -Delimiter ";" -NoTypeInformation;
   