#include "userfs.h"
#include <algorithm>
#include <cstddef>
#include <memory>
#include <stddef.h>
#include <string>
#include <utility>
#include <vector>
#include <list>

enum {
	BLOCK_SIZE = 512,
	MAX_FILE_SIZE = 1024 * 1024 * 100,
};

static ufs_error_code ufs_err = UFS_ERR_NO_ERR;

struct block {
	char memory[BLOCK_SIZE];
};

using block_list = std::list<block>;

struct file {
    std::string name;
	block_list blocks;
	size_t num_blocks;
	size_t file_size; // in bytes
	int refs = 0;

	file() = default;
	file(const std::string& name) :
        name(name),
        blocks(),
        num_blocks(0),
        file_size(0),
        refs(0) {}

	int append_block() {
	    if ((num_blocks + 1) * BLOCK_SIZE > MAX_FILE_SIZE) {
    		return 1;
    	}

	    blocks.emplace_back();
		++num_blocks;
		return 0;
	}
};

using shared_file = std::shared_ptr<file>;
using file_list = std::list<shared_file>;

struct filedesc {
	shared_file atfile;
	int mode;
	block_list::iterator block_iter;
	size_t curr_size;
	size_t block_pos;
	bool onbegin;

	filedesc() = default;
	filedesc(shared_file& file, int mode) :
            atfile(file),
            mode(mode),
            block_iter(file->blocks.begin()),
            curr_size(0),
            block_pos(0),
            onbegin(true) {
		++(atfile->refs);
	}

	~filedesc() {
	    --(atfile->refs);
	}
};

using filedesc_vec = std::vector<std::unique_ptr<filedesc>>;
static file_list files;
static filedesc_vec file_descriptors;

ufs_error_code ufs_errno()
{
	return ufs_err;
}

// ===========[CODE]============

class desc_iter_base {
protected:
    filedesc& desc_;

    void advance() {
        if (desc_.block_pos >= BLOCK_SIZE - 1) {
            ++(desc_.block_iter);
            desc_.block_pos = 0;
        } else {
            ++(desc_.block_pos);
        }
    }

    void back() {
        if (desc_.block_pos == 0) {
            --(desc_.block_iter);
            desc_.block_pos = BLOCK_SIZE - 1;
        } else {
            --(desc_.block_pos);
        }
    }

public:
    explicit desc_iter_base(filedesc& desc) : desc_(desc) {}

    bool atend() {
        return desc_.block_iter == desc_.atfile->blocks.end();
    }

    bool atbegin() {
        return desc_.onbegin;
    }

    void return_to_begin() {
        desc_.block_iter = desc_.atfile->blocks.begin();
        desc_.onbegin = atend();
    }

    char& operator*() {
        return desc_.block_iter->memory[desc_.block_pos];
    }
};

class desc_write_iter : public desc_iter_base {
private:
    void move_to_prev_block() {
        --desc_.block_iter;
        desc_.block_pos = 0;
    }

public:
    explicit desc_write_iter(filedesc& desc) : desc_iter_base(desc) {}

    int add_block() {
        if (desc_.atfile->append_block()) {
            return 1;
        }
        move_to_prev_block();
        return 0;
    }

    desc_write_iter& operator++() {
        advance();
        if (atend()) {
            add_block();
        }

        auto& fsize = desc_.atfile->file_size;
        fsize = std::max(fsize, ++(desc_.curr_size));

        return *this;
    }

    desc_write_iter& operator--() {
        back();
        return *this;
    }
};

class desc_read_iter : public desc_iter_base {
public:
    explicit desc_read_iter(filedesc& desc) : desc_iter_base(desc) {}

    bool atend() {
        return desc_.block_iter == desc_.atfile->blocks.end()
               || desc_.atfile->file_size <= desc_.curr_size;
    }

    desc_read_iter& operator++() {
        advance();
        ++(desc_.curr_size);
        return *this;
    }

    desc_read_iter& operator--() {
        back();
        return *this;
    }
};

file_list::iterator find_file(const std::string& name) {
    auto file_iter = files.begin();
    for (; file_iter != files.end()
           && (*file_iter)->name != name; ++file_iter) {}
    return file_iter;
}

shared_file find_or_create_file(const char* filename, int flags) {
    std::string filename_str(filename);
    auto file_iter = find_file(filename_str);

    shared_file f = (file_iter == files.end()) ? nullptr : *file_iter;
    if (f == nullptr && (flags & UFS_CREATE)) {
        files.push_back(std::make_shared<file>(filename_str));
        f = files.back();
    }

    return f;
}

bool is_fd_valid(int fd) {
    return fd >= 0 && fd < (int)file_descriptors.size();
}

filedesc* get_desc(int fd) {
    if (!is_fd_valid(fd)) {
        ufs_err = UFS_ERR_NO_FILE;
        return nullptr;
    }
    filedesc* desc = file_descriptors[fd].get();
    ufs_err = desc == nullptr ? UFS_ERR_NO_FILE : ufs_err;
    return desc;
}

int
ufs_open(const char *filename, int flags)
{
    flags |= !(flags & UFS_READ_WRITE) ? UFS_READ_WRITE : 0;
    shared_file f = find_or_create_file(filename, flags);
    if (f == nullptr) {
        ufs_err = UFS_ERR_NO_FILE;
        return -1;
    }

    int fd = -1;
    for (int i = file_descriptors.size()-1; i >= 0; --i) {
        fd = (file_descriptors[i] == nullptr) ? i : fd;
    }
    if (fd == -1) {
        file_descriptors.push_back(nullptr);
        fd = file_descriptors.size() - 1;
    }

    file_descriptors[fd] = std::make_unique<filedesc>(f, flags);
    return fd;
}

ssize_t
ufs_write(int fd, const char *buf, size_t size)
{
    filedesc* desc;
    if ((desc = get_desc(fd)) == nullptr) {
        return -1;
    }
    if (!(desc->mode & UFS_WRITE_ONLY)) {
        ufs_err = UFS_ERR_NO_PERMISSION;
        return -1;
    }

    desc_write_iter iter(*desc);
    if (size > 0 && iter.atend()) {
        iter.add_block();
    }

    size_t i = 0;
    bool overflow_flag = false;
    for (; i < size; ++i) {
        *iter = buf[i];
        if ((++iter).atend()) {
            overflow_flag = true;
            break;
        }
    }

    if (overflow_flag && i == 0) {
        ufs_err = UFS_ERR_NO_MEM;
        return -1;
    }

    if (overflow_flag) {
        ++i;
    }

    return i;
}

ssize_t
ufs_read(int fd, char *buf, size_t size)
{
    filedesc* desc;
    if ((desc = get_desc(fd)) == nullptr) {
        return -1;
    }
    if (!(desc->mode & UFS_READ_ONLY)) {
        ufs_err = UFS_ERR_NO_PERMISSION;
        return -1;
    }

    desc_read_iter iter(*desc);
    if (iter.atbegin()) {
        iter.return_to_begin();
    }

    size_t i = 0;
    for (; !iter.atend() && size--; ++i, ++iter) {
        buf[i] = *iter;
    }

    return i;
}

int
ufs_close(int fd)
{
    if (get_desc(fd) == nullptr) {
        return -1;
    }
    file_descriptors[fd] = std::unique_ptr<filedesc>(nullptr);
    return 0;
}

int
ufs_delete(const char *filename)
{
    auto file_iter = find_file(filename);
    if (file_iter == files.end()) {
        ufs_err = UFS_ERR_NO_FILE;
        return -1;
    }

    files.erase(file_iter);
    return 0;
}

template<typename T>
T ceildiv(T a, T b) {
    return (a / b) + (a % b ? 1 : 0);
}

#if NEED_RESIZE

int
ufs_resize(int fd, size_t new_size)
{
    filedesc* desc;
    if ((desc = get_desc(fd)) == nullptr) {
        return -1;
    }
    if (!(desc->mode & UFS_WRITE_ONLY)) {
        ufs_err = UFS_ERR_NO_PERMISSION;
        return -1;
    }
    if (new_size > MAX_FILE_SIZE) {
        ufs_err = UFS_ERR_NO_MEM;
        return -1;
    }

    auto& curr_file = *desc->atfile.get();
    size_t num_new_blocks = ceildiv<size_t>(new_size, BLOCK_SIZE);
    if (new_size > curr_file.file_size) {
        size_t blocks_to_add = num_new_blocks - curr_file.num_blocks;
        while (blocks_to_add--) {
            curr_file.blocks.emplace_back();
        }
    } else if (new_size < curr_file.file_size) {
        size_t blocks_to_remove = curr_file.num_blocks - num_new_blocks;
        while (blocks_to_remove--) {
            curr_file.blocks.pop_back();
            --curr_file.num_blocks;
        }
        curr_file.file_size = new_size;

        auto iter = --(curr_file.blocks.end());
        for (auto& desc_in_vec : file_descriptors) {
            if (desc_in_vec.get() != nullptr
                    && desc_in_vec->atfile.get() == &curr_file
                    && desc_in_vec->curr_size > new_size) {
                desc_in_vec->block_iter = iter;
                desc_in_vec->block_pos = new_size % BLOCK_SIZE;
                desc_in_vec->curr_size = new_size;
            }
        }
    }

    return 0;
}

#endif

void
ufs_destroy(void)
{
    filedesc_vec tmp_fds;
    std::swap(file_descriptors, tmp_fds);

    file_list tmp_files;
    std::swap(files, tmp_files);
}
