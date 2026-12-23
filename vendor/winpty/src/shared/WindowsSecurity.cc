// Copyright (c) 2016 Ryan Prichard
//
// Permission is hereby granted, free of charge, to any person obtaining a copy
// of this software and associated documentation files (the "Software"), to
// deal in the Software without restriction, including without limitation the
// rights to use, copy, modify, merge, publish, distribute, sublicense, and/or
// sell copies of the Software, and to permit persons to whom the Software is
// furnished to do so, subject to the following conditions:
//
// The above copyright notice and this permission notice shall be included in
// all copies or substantial portions of the Software.
//
// THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
// IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
// FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
// AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
// LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING
// FROM, OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS
// IN THE SOFTWARE.

#include "WindowsSecurity.h"
#include "OwnedHandle.h"
#include "WinptyAssert.h"

HANDLE createPrivatePipe(LPCWSTR name, DWORD access, DWORD outSize, DWORD inSize) {
    HANDLE h = nullptr;
    if (!OpenThreadToken(GetCurrentThread(), TOKEN_QUERY, FALSE, &h)) {
        ASSERT(GetLastError() == ERROR_NO_TOKEN);
        ASSERT(OpenProcessToken(GetCurrentProcess(), TOKEN_QUERY, &h));
    }
    OwnedHandle token(h);
    // TokenOwner can name a group. Grant access only to this user.
    alignas(TOKEN_USER) BYTE data[sizeof(TOKEN_USER) + SECURITY_MAX_SID_SIZE];
    DWORD size = 0;
    ASSERT(GetTokenInformation(h, TokenUser, data, sizeof(data), &size));
    token.dispose();
    PSID user = reinterpret_cast<TOKEN_USER *>(data)->User.Sid;
    alignas(DWORD) BYTE storage[sizeof(ACL) + sizeof(ACCESS_ALLOWED_ACE) + SECURITY_MAX_SID_SIZE];
    auto acl = reinterpret_cast<PACL>(storage);
    ASSERT(InitializeAcl(acl, sizeof(storage), ACL_REVISION));
    ASSERT(AddAccessAllowedAce(acl, ACL_REVISION, GENERIC_ALL, user));
    SECURITY_DESCRIPTOR descriptor;
    ASSERT(InitializeSecurityDescriptor(&descriptor, SECURITY_DESCRIPTOR_REVISION));
    ASSERT(SetSecurityDescriptorDacl(&descriptor, TRUE, acl, FALSE));
    SECURITY_ATTRIBUTES attributes{sizeof(SECURITY_ATTRIBUTES), &descriptor, FALSE};
    return CreateNamedPipeW(name, access | FILE_FLAG_FIRST_PIPE_INSTANCE | FILE_FLAG_OVERLAPPED,
                            PIPE_REJECT_REMOTE_CLIENTS, 1, outSize, inSize, 30000, &attributes);
}
